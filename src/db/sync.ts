import type { Logger } from "../handlers/types.js";
import type { MonzoClient } from "../monzo/client.js";
import { MonzoApiError } from "../monzo/errors.js";
import type { Account } from "../monzo/types.js";
import type { TransactionRepository, UpsertOutcome } from "./repository.js";

const DAY_MS = 24 * 60 * 60 * 1000;
const PAGE_SIZE = 100;
/** Monzo only serves the last 90 days once a login is older than 5 minutes; stay just inside it. */
const HISTORY_LIMIT_DAYS = 89;
/**
 * Monzo refuses to list more than about a year at once (`bad_request.invalid_time_range`), and without
 * `since` it only looks back a month, so long ranges are fetched in windows of this size.
 */
const WINDOW_DAYS = 180;
/** Where history starts if the account's opening date is unknown: before Monzo had any customers. */
const EARLIEST_HISTORY = "2015-01-01T00:00:00Z";

export interface SyncOptions {
  /**
   * Fetch from this RFC 3339 timestamp. Default: the whole history on an account's first sync (or as
   * much as Monzo allows), then chosen by `defaultSince`.
   */
  since?: string;
  /** Fetch the whole history (only works in the first 5 minutes after `login`). */
  full?: boolean;
  /** How far back each incremental sync re-reads, to pick up settlements and edits. */
  reconcileDays?: number;
  now?: Date;
  /** The account object, if the caller already has it (saves an API call). */
  account?: Account;
}

export interface SyncResult {
  accountId: string;
  since: string;
  fetched: number;
  inserted: number;
  updated: number;
}

/**
 * Where an incremental sync should start: the full 89 day window when the database has nothing for
 * the account, otherwise `reconcileDays` back (or from the newest stored transaction if that is older,
 * e.g. after downtime), never further back than Monzo allows.
 */
export function defaultSince(latestStored: Date | undefined, reconcileDays: number, now = new Date()): string {
  const floor = now.getTime() - HISTORY_LIMIT_DAYS * DAY_MS;
  if (!latestStored) return new Date(floor).toISOString();
  const window = now.getTime() - reconcileDays * DAY_MS;
  const sinceLatest = latestStored.getTime() - DAY_MS;
  return new Date(Math.max(floor, Math.min(window, sinceLatest))).toISOString();
}

/**
 * Split everything since `since` into ranges Monzo accepts, oldest first. `since` is inclusive and
 * `before` exclusive, so windows that meet neither miss nor repeat a transaction. The last one is
 * open-ended, to include anything that arrives during the sync.
 */
export function historyWindows(since: string, now = new Date()): Array<{ since: string; before?: string }> {
  const windows: Array<{ since: string; before?: string }> = [];
  let start = since;
  for (;;) {
    const end = Date.parse(start) + WINDOW_DAYS * DAY_MS;
    if (!(end < now.getTime())) return [...windows, { since: start }];
    const before = new Date(end).toISOString();
    windows.push({ since: start, before });
    start = before;
  }
}

/** Pull an account's transactions, pots and balance from the API into Postgres. */
export async function syncAccount(
  monzo: MonzoClient,
  repo: TransactionRepository,
  accountId: string,
  opts: SyncOptions = {},
): Promise<SyncResult> {
  const account = opts.account ?? (await monzo.listAccounts()).find((a) => a.id === accountId);
  if (account) await repo.upsertAccount(account);

  const now = opts.now ?? new Date();
  const opened = account?.created || EARLIEST_HISTORY;
  const firstSync = !opts.full && !opts.since && !(await repo.hasSynced(accountId));
  let since = opts.full || firstSync
    ? opened
    : (opts.since ?? defaultSince(await repo.latestTransactionCreated(accountId), opts.reconcileDays ?? 14, now));

  const counts: Record<UpsertOutcome, number> = { inserted: 0, updated: 0, unchanged: 0 };
  let fetched = 0;
  const fetchFrom = async (start: string) => {
    for (const window of historyWindows(start, now)) {
      let cursor = window.since;
      // Monzo returns transactions oldest first; page by passing the last id seen as `since`.
      for (;;) {
        const page = await monzo.listTransactions(accountId, { since: cursor, before: window.before, limit: PAGE_SIZE, expandMerchant: true });
        for (const tx of page) counts[await repo.upsertTransaction(tx, "sync")]++;
        fetched += page.length;
        const last = page.at(-1);
        if (page.length < PAGE_SIZE || !last || last.id === cursor) break;
        cursor = last.id;
      }
    }
  };
  try {
    await fetchFrom(since);
  } catch (err) {
    // Nobody asked for the whole history: if it is too long since the login, settle for what Monzo still serves.
    if (!firstSync || fetched > 0 || !(err instanceof MonzoApiError && err.needsRecentLogin)) throw err;
    since = defaultSince(undefined, 0, now);
    await fetchFrom(since);
  }

  await repo.upsertPots(accountId, await monzo.listPots(accountId));
  await repo.recordBalance(accountId, await monzo.getBalance(accountId));
  await repo.recordSync(accountId, { since, count: fetched });
  return { accountId, since, fetched, inserted: counts.inserted, updated: counts.updated };
}

/**
 * Re-syncs on an interval. Webhooks deliver new transactions instantly, but Monzo sends no event when
 * a transaction settles or its notes change, so this keeps those up to date and fills any gaps.
 */
export class SyncScheduler {
  private timer: NodeJS.Timeout | undefined;
  private running: Promise<void> | undefined;

  constructor(
    private readonly deps: {
      monzo: MonzoClient;
      repo: TransactionRepository;
      /** The accounts to sync (personal, joint...). */
      accounts: () => Promise<Account[]>;
      log: Logger;
      intervalMs: number;
      reconcileDays: number;
    },
  ) {}

  start(): void {
    void this.runOnce();
    if (this.deps.intervalMs > 0) {
      this.timer = setInterval(() => void this.runOnce(), this.deps.intervalMs);
      this.timer.unref();
    }
  }

  /**
   * Run a sync now, unless one is already running (then wait for that one). Never throws.
   * `full` fetches all history, which Monzo only allows within 5 minutes of logging in.
   */
  runOnce(opts: { full?: boolean } = {}): Promise<void> {
    this.running ??= (async () => {
      try {
        const accounts = await this.deps.accounts();
        // One account failing (e.g. a joint account awaiting approval) must not stop the others.
        for (const account of accounts) {
          try {
            const r = await syncAccount(this.deps.monzo, this.deps.repo, account.id, {
              reconcileDays: this.deps.reconcileDays,
              full: opts.full,
              account,
            });
            this.deps.log.info("database sync complete", { ...r });
          } catch (err) {
            const error = err instanceof Error ? err.message : String(err);
            this.deps.log.error("database sync failed", { account: account.id, error });
            await this.deps.repo.recordSync(account.id, { error }).catch(() => {});
          }
        }
      } catch (err) {
        this.deps.log.error("database sync failed", { error: err instanceof Error ? err.message : String(err) });
      } finally {
        this.running = undefined;
      }
    })();
    return this.running;
  }

  async stop(): Promise<void> {
    if (this.timer) clearInterval(this.timer);
    await this.running;
  }
}
