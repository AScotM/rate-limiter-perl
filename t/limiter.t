use strict;
use warnings;
use FindBin qw($Bin);
use lib "$Bin/../lib";
use Test::More;
use RateLimiter;
use RateLimiter::Pool;

my $now = 0;
my %time = (clock => sub { $now }, sleeper => sub { $now += shift });

for my $algorithm (qw(token leaky sliding)) {
    $now = 0;
    my $r = RateLimiter->new(2, 4, %time, algorithm => $algorithm, history => 2);
    ok($r->allow_requests(4), "$algorithm initial burst");
    ok(!$r->allow_request, "$algorithm rejects excess");
    my $delay = $algorithm eq 'sliding' ? 2 : 0.5;
    is($r->get_wait_time, $delay, "$algorithm predicted delay");
    my $result = $r->request(1, wait => 1, timeout => 3);
    is($result->{status}, 'granted', "$algorithm waited successfully");
    is($result->{wait_seconds}, $delay, "$algorithm elapsed time");
    is($result->{retry_after_seconds}, 0, 'no retry after grant');
    my $stats = $r->get_statistics;
    is($stats->{total_checks}, 3, 'one check per request');
    is($stats->{total_denied}, 1, 'retries are not denials');
    is($stats->{total_wait_successes}, 1, 'waited grant');
    is($stats->{total_tokens_granted}, 5, 'token count');
    is(scalar @{$r->get_history}, 2, 'bounded history');
    $r->get_history->[0]{status} = 'edited';
    is($r->get_history->[0]{status}, 'denied', 'history copy');
    $r->reset;
    ok($r->is_full, 'reset balance');
    is($r->get_statistics->{total_checks}, 0, 'reset counters');
    ok($r->consume(0.5), 'fractional cost');
    is($r->get_available_percentage, 0.875, 'fraction remaining');
}

$now = 0;
my $late = RateLimiter->new(10, 1, clock => sub { $now },
    sleeper => sub { $now += shift() + 0.03 });
$late->consume;
ok(!$late->wait_for_tokens(1, 0.08), 'oversleep never grants after deadline');
ok($late->is_full, 'late wake-up preserves credit');
is($late->get_statistics->{total_timeouts}, 1, 'one timeout');
ok($late->wait_for_tokens(1, 0), 'zero timeout permits immediate grant');

$now = 0;
my $r = RateLimiter->new(1, 1, %time);
$r->consume;
ok(!$r->wait_for_tokens(1, 1), 'deadline itself is excluded');
ok($r->consume, 'credit left at boundary');
ok(!$r->wait_for_tokens(1, 2, sub { $now >= 1.04 }), 'cancel while waiting');
is($r->get_statistics->{total_cancellations}, 1, 'cancel counted');
ok($r->wait_and_consume, 'blocking alias');
is($r->get_statistics->{total_denied}, 2, 'terminal outcomes only');
is_deeply($r->get_history, [], 'history off by default');

$now = 0;
my $window = RateLimiter->new(1, 2, %time, algorithm => 'sliding');
$window->consume;
$now = 1;
$window->consume;
is($window->get_wait_time(2), 2, 'wait for both expirations');
eval { $window->reconfigure(rate => 2) };
like($@, qr/active sliding/, 'reject change to live window');
$now = 2;
is($window->get_available_tokens, 1, 'expire only first grant');
$window->reset->reconfigure(rate => 2);
is($window->get_rate, 2, 'reset permits reconfiguration');

my $pool = RateLimiter::Pool->new(1, 1, %time, max_clients => 2);
ok($pool->for_client('a')->consume, 'first client');
ok(!$pool->for_client('a')->consume, 'client state persists');
ok($pool->for_client('b')->consume, 'different client');
eval { $pool->for_client('c') };
like($@, qr/Client limit/, 'bounded pool');
$pool->remove_client('a');
ok($pool->for_client('c')->consume, 'explicit removal');

for my $args ([0,1], [1,-1], [1,1,typo=>1], [1,1,history=>-1],
              [1,1,algorithm=>'invalid'], [1,1,clock=>42]) {
    eval { RateLimiter->new(@$args) };
    ok($@, 'invalid configuration rejected');
}
done_testing;
