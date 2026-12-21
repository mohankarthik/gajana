# Amazon.in Monthly Reclassifier Plugin

Reclassifies monthly Amazon.in spend out of the `Expense:Household` holding
bucket by parsing read-only Gmail order confirmations (`auto-confirm@amazon.in`)
and cancellation emails (`order-update@amazon.in`), classifying each line item,
netting orders already booked outside `Expense:Household` in `CC Transactions`,
and posting an idempotent **zero-sum** journal block to `Cash Transactions`.

Raw credit-card rows are never split, so `statement_reconciler` invariants stay intact.

## CLI Usage

```bash
# Dry-run previous completed calendar month
python run_amazon_reclassifier.py --dry-run

# Explicit month
python run_amazon_reclassifier.py --month 2026-11

# Offline replay against local CSV + Gmail fixture
python run_amazon_reclassifier.py --month 2026-11 --csv-db-path /tmp/db --gmail-fixture emails.json --no-llm
```

## Idempotency & Journal Format

Rows written to `Cash Transactions` (`B:G`, dated month-end):
- One Debit row per target category with marker `auto:amazon-reclass:YYYY-MM:<category>`
- One consolidated Credit offset row in `Expense:Household` with marker `auto:amazon-reclass:YYYY-MM:offset`

Re-running for a month whose marker already exists is a strict no-op.

## Suggested Cron Schedule

Configured in `crontab` to run on the 5th of each month at 09:00 IST (guarded with
`--min-month 2027-01` so earlier months with manual/DSAR backfills are skipped as
strict no-ops):

```cron
0 9 5 * * cd /app && python run_amazon_reclassifier.py --min-month 2027-01
```
