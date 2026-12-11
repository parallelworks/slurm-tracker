# gridengine-tracker

Reads a Grid Engine accounting file and posts the core hours of each finished job to ACTIVATE allocations as usage events. ACTIVATE prices the usage with the unit and SKU rates set by an organization admin, and the Allocation Cost Dashboard reports it by allocation, user, and SKU.

It is the Grid Engine counterpart of `slurm-tracker` and shares its build and release. It differs in three ways. It reads the accounting file and runs no Grid Engine commands, so it can run on any Linux host that can read a copy of the file. It reports a job once, when the job finishes, because Grid Engine writes accounting records only at job end. It records every job it posts in a state file, so it can be run on a schedule over the same file without posting a job twice.

## Requirements

- Read access to the accounting file, usually `$SGE_ROOT/$SGE_CELL/common/accounting`.
- Linux with kernel 3.2 or later on the host that runs the binary. On an older cluster, run it on another host and read the file over SSH (see below).
- An ACTIVATE API key in `PW_API_KEY`. The key's user must be an organization admin, because each event is attributed to the job's owner. A job owner whose Linux username matches an ACTIVATE username is linked to that user; other owners are recorded by name.

## Setting up ACTIVATE

1. Under Monitor > Allocations > Units, create a unit such as `core-hour`. Turn on **Track usage in USD** and set the cost per core hour to show usage in dollars.
2. In that unit, create a SKU for each rate, for example `cpu-core-hour` at 1x and `gpu-core-hour` at a higher multiplier. A usage event's amount is quantity x SKU rate x unit rate.
3. Create one allocation of type **Custom unit** for each group to be reported, using the unit above.
4. Use `gridengine-tracker --dry-run` (below) to see the projects, departments, Unix groups, queues, and users in the file before deciding on the mapping.

## Configuration

`config.gridengine.sample.json`:

```json
{
  "groupBy": ["project", "group"],
  "allocations": {"lab-a": "lab-a-onprem", "lab-b": "lab-b-onprem"},
  "defaultAllocation": "",
  "queues": {"gpu.q": "gpu-core-hour"},
  "defaultSku": "cpu-core-hour",
  "cluster": "hpc"
}
```

| Field | Meaning |
|-------|---------|
| `groupBy` | Accounting fields tried in order to find a job's allocation: `project`, `department`, `group` (the job owner's Unix group), `account` (the `qsub -A` string), or `owner`. Default `["project", "department", "group"]`. |
| `allocations` | Map from a `groupBy` value to an allocation name. |
| `defaultAllocation` | Allocation for jobs that match nothing. Leave empty to leave those jobs unposted; they are counted in the output and posted on a later run once mapped. |
| `queues` | Map from a cluster queue to a SKU code. |
| `defaultSku` | SKU for queues that are not mapped. |
| `cluster` | Name recorded on each usage event. |

## Usage

```bash
# Look at the file first. Needs no API key and posts nothing.
gridengine-tracker --accounting /path/to/accounting --since 2027-01-01 --dry-run

# Post usage.
export PW_API_KEY=pwt_...
gridengine-tracker --accounting /path/to/accounting --since 2027-01-01 --org my-org --config config.json
```

| Flag | Default | Meaning |
|------|---------|---------|
| `--accounting` | required | Accounting file. A `.gz` file is read compressed, and `-` reads standard input. |
| `--since` | required | Report jobs that ended on or after this date. Keep it fixed between runs. |
| `--config` | `config.json` | Mapping file. |
| `--state-file` | `gridengine-tracker.db` | Record of posted jobs. Keep it on a local disk and back it up; losing it means jobs would be posted again. |
| `--org` | | ACTIVATE organization name. |
| `--api-server` | `PW_PLATFORM_HOST`, then the address in the API key | ACTIVATE address. |
| `--dry-run` | | Print totals by allocation, queue, project, department, group, and user, and post nothing. |
| `--retry-unconfirmed` | | Post again the jobs whose last attempt got no clear answer (see below). |
| `--workers` | 8 | Simultaneous requests. |

To run every 15 minutes from cron:

```cron
PW_API_KEY=pwt_...
*/15 * * * * cd /opt/gridengine-tracker && ./gridengine-tracker --accounting /path/to/accounting --since 2027-01-01 --org my-org >> tracker.log 2>&1
```

To run on another host, read the file over SSH:

```bash
ssh cluster-head cat /path/to/accounting | gridengine-tracker --accounting - --since 2027-01-01 --org my-org
```

When the accounting file is rotated, run once over the rotated file as well. Jobs already posted are skipped.

## What is counted

Each finished run of a job or array task is posted once, with quantity slots x (end time - start time) in hours. A rescheduled job has a record for each run, and each run is posted. Jobs that never started, or ran for no time, are skipped. Records for the individual tasks of a tightly integrated parallel job (`pe_taskid` other than `NONE`) are skipped, because the job's own record already covers all of its slots. Jobs still running are posted after they finish.

Each event carries the job number, array task number, job name, queue, host, slots, Unix group, project, department, and cluster as metadata.

Usage events are not checked for duplicates by ACTIVATE, so the state file is what prevents double counting. A job is marked in the state file before it is posted and confirmed after ACTIVATE accepts it. If ACTIVATE refuses an event (for example, an allocation or SKU that does not exist), the mark is removed and the job is tried again on the next run. If the request fails without a clear answer, such as a timeout, the job stays marked as unconfirmed and is not posted again automatically, because ACTIVATE may have recorded it. Check the allocation's Usage events tab, then run with `--retry-unconfirmed` if the events are missing. A run stops after 20 failures and exits with an error.

## Supported versions

The parser reads fields by position up to `maxvmem`, which have the same positions in Sun Grid Engine 6.2, Son of Grid Engine 8.1, and the Univa and Altair releases that add fields at the end. It accepts timestamps in seconds or milliseconds and colons inside the job category. It is tested on records written by Son of Grid Engine 8.1.9 (`internal/gridengine/testdata`). Run `--dry-run` on a new site's file first: it reports any lines it cannot read, and a run stops if more than 1% of lines cannot be read.

## Limits

Usage is measured in core hours. GPU counts and memory are not read from the accounting file; price GPU queues with a SKU multiplier instead.
