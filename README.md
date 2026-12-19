# rate-limiter-perl 2.0.0

A Perl library for limiting work inside a single process, with a command-line
demonstration and a test suite. Each call to main.pl starts fresh. To enforce
limits in an application, keep the same limiter object alive between requests.

## Run

Use Perl with its core modules. No external CPAN packages or build step are
needed. Minimal Linux installations may package core modules separately.
The tests load Test::More and Test::Harness only when requested.

```bash
perl main.pl --test
perl main.pl --rate 5 --capacity 10 --requests 15
perl main.pl --capacity 2 --rate 4 --requests 6 --wait --timeout 0.4 --json
perl main.pl --help
```

The default demonstration starts with ten tokens. It attempts twelve
one-token requests without waiting. With immediate requests the first ten
usually succeed and the final two are denied. Timing can change this result.

## Use in a Perl program

```perl
use strict;
use warnings;
use FindBin qw($Bin);
use lib "$Bin/lib";
use RateLimiter::Pool;

my $pool = RateLimiter::Pool->new(5, 10, max_clients => 500);
my $client = $pool->for_client('worker-01');
my $result = $client->request(2, wait => 1, timeout => 0.5);
printf "%s after %.4f seconds\n", $result->{status}, $result->{wait_seconds};
```

A pool keeps separate budgets for client IDs. The default maximum is 1,000
clients. Adding another client at the cap raises an exception. Explicitly
calling remove_client releases a key and allows a fresh burst on reuse.
Choose trusted, stable identifiers and manage their lifetime in the caller.
Processes and threads do not share counters. There is no network listener,
persistent state, distributed coordination or automatic HTTP integration.

## Choose a policy

| Algorithm | Behavior |
| --- | --- |
| token | Starts full and refills continuously up to capacity |
| leaky | Starts with zero outstanding work and drains it continuously at the configured rate |
| sliding | Each accepted cost stays in the rolling budget for capacity divided by rate seconds |

Token and leaky meters make equivalent admission decisions at fixed settings.
The leaky meter models debt and does not schedule queued jobs. The sliding
window expires each grant independently. With rate 2 and capacity 6, spending
six tokens at once exhausts the sliding budget for three seconds. The token
bucket allows the next single token after half a second.

Fractional costs are allowed. A cost above capacity raises an exception.
A sliding window retains up to 100,000 distinct outstanding expiry entries
per limiter by default. Set max_events in the constructor to change the cap.
Reaching the cap raises an exception. This state is independent of history.
Resetting an active window discards its budget history and restores credit.

## Timing and counters

The limiter uses CLOCK_MONOTONIC. Timeout zero permits one immediate attempt.
A positive timeout excludes a grant at or after its deadline. A delayed wake-up
can return later than requested without spending the replenished tokens.
Cancellation callbacks run before an attempt, with sleeps capped at 50 ms
while cancellation is enabled. Keep callbacks fast and avoid re-entering the
limiter. The wait loop blocks the calling thread.

- total_checks counts completed requests. It equals total_grants plus total_denied.
- total_denied includes cancellations and timeouts. Retries affect total_wait_loops.
- wait_seconds records elapsed blocking-call time. Nonblocking calls report zero.
- retry_after_seconds estimates the additional delay for the same cost.
- mean_wait_seconds averages across all requests. grants_per_second measures
  successful requests since construction or reset, including the initial burst.
- created_at is a monotonic timestamp. uptime measures object lifetime.
- get_available_percentage returns a fraction from 0 to 1.

## Export

```bash
perl main.pl --client alpha --client beta --requests 20 --format csv > requests.csv
perl main.pl --algorithm sliding --history 3 --format json > sample.json
perl main.pl --algorithm leaky --format prometheus > limiter.prom
```

Repeated --client arguments rotate through clients. --requests is the total
across clients. JSON streams results and finishes with statistics. Single-client
statistics retain the original flat structure. Multiple clients have separate
statistics keyed by ID. --history N adds the last N results per client to JSON.
History defaults to zero. CSV emits one row per request. Prometheus exports a
single demo snapshot. Its counters start over on every invocation. Use a
long-lived application for continuous metrics and keep label cardinality low.

## Editing and testing

| Path | Purpose |
| --- | --- |
| main.pl | CLI, request simulation and output formatting |
| lib/RateLimiter.pm | Public API, waiting, cancellation, history and statistics |
| lib/RateLimiter/Policy.pm | Refill, drainage, expiry and admission costs |
| lib/RateLimiter/Pool.pm | Per-client object management |
| t/compatibility.t | Original thirteen API checks |
| t/limiter.t | Simulated clock, boundaries, algorithms and client isolation |
| t/cli.t | Export and command-line checks |

```bash
perl -Ilib -c main.pl
prove -lv t
perldoc lib/RateLimiter.pm
```

Keep main.pl and lib together. Existing callers can import RateLimiter with
use lib and use RateLimiter. Unknown constructor keys are rejected. The CLI
now requires --wait when specifying --timeout.

## License

GNU General Public License version 3. See LICENSE.
