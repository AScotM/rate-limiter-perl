#!/usr/bin/env perl
use strict;
use warnings;

package RateLimiter;
use strict;
use warnings;
use Time::HiRes qw(clock_gettime CLOCK_MONOTONIC sleep);
use Scalar::Util qw(looks_like_number blessed);
use POSIX qw(isfinite);
use Carp qw(croak);

sub _now { clock_gettime(CLOCK_MONOTONIC) }

sub _number {
    my ($value, $name, $allow_zero) = @_;
    croak "$name must be defined" unless defined $value;
    croak "$name must be numeric" if ref($value) || !looks_like_number($value);
    my $n = 0 + $value;
    croak "$name must be finite" unless isfinite($n);
    croak "$name must be nonnegative" if $allow_zero && $n < 0;
    croak "$name must be positive" if !$allow_zero && $n <= 0;
    return $n;
}

sub new {
    my ($class, $rate, $capacity, %options) = @_;
    $rate = _number($rate, 'Rate', 0);
    $capacity = _number($capacity, 'Capacity', 0);
    my $now = _now();
    my $self = bless {
        rate => $rate,
        capacity => $capacity,
        tokens => $capacity,
        last_refill => $now,
        created_at => $now,
        total_checks => 0,
        total_grants => 0,
        total_denied => 0,
        total_wait_loops => 0,
        total_wait_successes => 0,
        total_timeouts => 0,
        total_cancellations => 0,
        total_tokens_granted => 0,
        total_wait_seconds => 0,
    }, $class;
    return $self;
}

sub _validate_object {
    my ($self) = @_;
    croak 'Invalid RateLimiter object' unless blessed($self) && $self->isa(__PACKAGE__);
    return 1;
}

sub _validate_count {
    my ($self, $count) = @_;
    _validate_object($self);
    $count = _number($count, 'Count', 0);
    croak "Count ($count) exceeds bucket capacity ($self->{capacity})" if $count > $self->{capacity};
    return $count;
}

sub _refill {
    my ($self) = @_;
    my $now = _now();
    my $elapsed = $now - $self->{last_refill};
    return if $elapsed <= 0;
    $self->{last_refill} = $now;
    if ($elapsed >= $self->{capacity} / $self->{rate}) {
        $self->{tokens} = $self->{capacity};
    } else {
        my $addition = $elapsed * $self->{rate};
        $self->{tokens} += $addition;
        $self->{tokens} = $self->{capacity} if $self->{tokens} > $self->{capacity};
    }
}

sub _try_consume {
    my ($self, $count) = @_;
    $count = $self->_validate_count($count);
    $self->_refill();
    $self->{total_checks}++;
    if ($self->{tokens} >= $count) {
        $self->{tokens} -= $count;
        $self->{total_grants}++;
        $self->{total_tokens_granted} += $count;
        return 1;
    }
    $self->{total_denied}++;
    return 0;
}

sub consume {
    my ($self, $count) = @_;
    return $self->_try_consume(defined($count) ? $count : 1);
}
sub allow_request { $_[0]->_try_consume(1) }
sub allow_requests { $_[0]->_try_consume($_[1]) }

sub get_available_tokens_raw {
    my ($self) = @_;
    _validate_object($self);
    $self->_refill();
    return $self->{tokens};
}
sub get_available_tokens { int($_[0]->get_available_tokens_raw()) }
sub get_available_tokens_int { $_[0]->get_available_tokens() }
sub get_available_percentage { $_[0]->get_available_tokens_raw() / $_[0]->get_capacity() }
sub get_capacity { _validate_object($_[0]); $_[0]->{capacity} }
sub get_rate { _validate_object($_[0]); $_[0]->{rate} }
sub is_full { $_[0]->get_available_tokens_raw() >= $_[0]->get_capacity() - 1e-9 ? 1 : 0 }

sub get_wait_time {
    my ($self, $count) = @_;
    $count = $self->_validate_count(defined($count) ? $count : 1);
    $self->_refill();
    return 0 if $self->{tokens} >= $count;
    return ($count - $self->{tokens}) / $self->{rate};
}

sub wait_for_tokens {
    my ($self, $count, $max_wait, $cancel) = @_;
    $count = $self->_validate_count(defined($count) ? $count : 1);
    $max_wait = _number($max_wait, 'Max wait', 1) if defined $max_wait;
    croak 'Cancellation callback must be a code reference' if defined($cancel) && ref($cancel) ne 'CODE';
    my $started = _now();
    my $waited = 0;
    my $deadline = defined($max_wait) ? $started + $max_wait : undef;
    while (1) {
        if ($cancel && $cancel->()) {
            $self->{total_cancellations}++;
            $self->{total_wait_seconds} += _now() - $started;
            return 0;
        }
        if ($self->_try_consume($count)) {
            my $elapsed = _now() - $started;
            if ($waited) {
                $self->{total_wait_successes}++;
            }
            $self->{total_wait_seconds} += $elapsed;
            return 1;
        }
        my $now = _now();
        if (defined($deadline) && $now >= $deadline) {
            $self->{total_timeouts}++;
            $self->{total_wait_seconds} += $now - $started;
            return 0;
        }
        my $delay = $self->get_wait_time($count);
        $delay = 0.0001 if $delay < 0.0001;
        $delay = 0.05 if $cancel && $delay > 0.05;
        if (defined $deadline) {
            my $remaining = $deadline - $now;
            $delay = $remaining if $delay > $remaining;
        }
        $self->{total_wait_loops}++;
        $waited = 1;
        sleep($delay) if $delay > 0;
    }
}

sub wait_and_consume {
    my ($self, $count) = @_;
    return $self->wait_for_tokens(defined($count) ? $count : 1, undef);
}

sub reconfigure {
    my ($self, %changes) = @_;
    _validate_object($self);
    $self->_refill();
    my $rate = exists($changes{rate}) ? _number($changes{rate}, 'Rate', 0) : $self->{rate};
    my $capacity = exists($changes{capacity}) ? _number($changes{capacity}, 'Capacity', 0) : $self->{capacity};
    croak 'Unknown configuration option' if grep { $_ ne 'rate' && $_ ne 'capacity' } keys %changes;
    $self->{rate} = $rate;
    $self->{capacity} = $capacity;
    $self->{tokens} = $capacity if $self->{tokens} > $capacity;
    $self->{last_refill} = _now();
    return $self;
}

sub reset {
    my ($self) = @_;
    _validate_object($self);
    $self->{tokens} = $self->{capacity};
    $self->{last_refill} = _now();
    $self->{$_} = 0 for qw(total_checks total_grants total_denied total_wait_loops total_wait_successes total_timeouts total_cancellations total_tokens_granted total_wait_seconds);
    return $self;
}

sub get_statistics {
    my ($self) = @_;
    _validate_object($self);
    $self->_refill();
    return {
        (map { $_ => $self->{$_} } qw(rate capacity tokens created_at total_checks total_grants total_denied total_wait_loops total_wait_successes total_timeouts total_cancellations total_tokens_granted total_wait_seconds)),
        available_tokens_int => int($self->{tokens}),
        uptime => _now() - $self->{created_at},
    };
}

sub as_string {
    my ($self) = @_;
    return sprintf('RateLimiter(rate=%.3f, capacity=%.3f, tokens=%.3f)', $self->{rate}, $self->{capacity}, $self->get_available_tokens_raw());
}

1;

package main;
use strict;
use warnings;
use Getopt::Long qw(GetOptions);
use JSON::PP;
use Test::More ();

sub run_tests {
    Test::More->import();
    my $limiter = RateLimiter->new(10, 3);
    ok($limiter->consume(3), 'initial burst');
    ok(!$limiter->consume(1), 'empty bucket denies');
    ok($limiter->get_wait_time(1) > 0, 'wait time positive');
    ok(!$limiter->wait_for_tokens(3, 0), 'zero timeout');
    ok(!$limiter->wait_for_tokens(1, 1, sub { 1 }), 'cancellation');
    eval { $limiter->consume(4) };
    like($@, qr/exceeds bucket capacity/, 'impossible count rejected');
    eval { RateLimiter->new('NaN', 10) };
    ok($@, 'NaN rejected');
    eval { RateLimiter->new(1, 'Inf') };
    ok($@, 'infinity rejected');
    $limiter->reset();
    is($limiter->get_available_tokens(), 3, 'reset restores capacity');
    $limiter->reconfigure(rate => 20, capacity => 5);
    is($limiter->get_capacity(), 5, 'capacity reconfigured');
    is($limiter->get_rate(), 20, 'rate reconfigured');
    ok($limiter->wait_for_tokens(3, 0.1), 'wait succeeds with tokens');
    ok($limiter->get_statistics()->{total_grants} >= 1, 'grant tracked');
    done_testing();
}

sub usage {
    print <<'HELP';
Usage: perl main.pl [options]
  --rate NUMBER       Tokens replenished per second (default 5)
  --capacity NUMBER   Bucket capacity (default 10)
  --requests NUMBER   Number of demonstration requests (default 12)
  --tokens NUMBER     Tokens per request (default 1)
  --wait              Wait for tokens rather than reject
  --timeout NUMBER    Maximum wait per request in seconds
  --delay NUMBER      Delay between requests in seconds
  --json              Output JSON summary
  --test              Run built-in tests
  --help              Show help
HELP
}

sub main {
    my %opt = (rate => 5, capacity => 10, requests => 12, tokens => 1, delay => 0);
    GetOptions(
        'rate=f' => \$opt{rate},
        'capacity=f' => \$opt{capacity},
        'requests=i' => \$opt{requests},
        'tokens=f' => \$opt{tokens},
        'wait!' => \$opt{wait},
        'timeout=f' => \$opt{timeout},
        'delay=f' => \$opt{delay},
        'json!' => \$opt{json},
        'test!' => \$opt{test},
        'help!' => \$opt{help},
    ) or die "Invalid arguments\n";
    if ($opt{help}) { usage(); return 0 }
    if ($opt{test}) { run_tests(); return 0 }
    die "Requests must be nonnegative\n" if $opt{requests} < 0;
    RateLimiter::_number($opt{delay}, 'Delay', 1);
    my $limiter = RateLimiter->new($opt{rate}, $opt{capacity});
    my @results;
    for my $i (1 .. $opt{requests}) {
        my $allowed = $opt{wait}
            ? $limiter->wait_for_tokens($opt{tokens}, $opt{timeout})
            : $limiter->consume($opt{tokens});
        my $entry = {
            request => $i,
            allowed => $allowed ? JSON::PP::true : JSON::PP::false,
            available_tokens => $limiter->get_available_tokens_raw(),
            wait_seconds => $allowed ? 0 : $limiter->get_wait_time($opt{tokens}),
        };
        push @results, $entry;
        printf "Request %d: %s (available %.3f)\n", $i, $allowed ? 'Allowed' : 'Denied', $entry->{available_tokens} unless $opt{json};
        Time::HiRes::sleep($opt{delay}) if $opt{delay} > 0 && $i < $opt{requests};
    }
    my $stats = $limiter->get_statistics();
    if ($opt{json}) {
        print JSON::PP->new->canonical->pretty->encode({ results => \@results, statistics => $stats });
    } else {
        print "\nStatistics:\n";
        printf "  %-22s %s\n", $_, $stats->{$_} for sort keys %$stats;
    }
    return 0;
}

exit(main()) unless caller;
