package RateLimiter;

use strict;
use warnings;
use Carp qw(croak);
use POSIX qw(isfinite);
use Scalar::Util qw(looks_like_number);
use Time::HiRes qw(clock_gettime CLOCK_MONOTONIC sleep);
use RateLimiter::Policy;

our $VERSION = '2.0.0';

sub _now { clock_gettime(CLOCK_MONOTONIC) }

sub _number {
    my ($value, $name, $allow_zero) = @_;
    croak "$name must be numeric" unless defined($value) && !ref($value) && looks_like_number($value);
    croak "$name must be finite" unless isfinite($value);
    croak "$name must be nonnegative" if $allow_zero && $value < 0;
    croak "$name must be positive" if !$allow_zero && $value <= 0;
    return 0 + $value;
}

sub _integer {
    my ($value, $name, $allow_zero) = @_;
    my $n = _number($value, $name, $allow_zero);
    croak "$name must be an integer" if int($n) != $n;
    return $n;
}

sub new {
    my ($class, $rate, $capacity, @options) = @_;
    croak 'Expected option pairs' if @options % 2;
    my %opt = @options;
    my %known = map { $_ => 1 } qw(algorithm history max_events clock sleeper);
    for my $key (keys %opt) {
        croak "Unknown configuration option: $key" unless $known{$key};
    }

    my $algorithm = $opt{algorithm} // 'token';
    croak 'Expected token, leaky or sliding' unless $algorithm =~ /\A(?:token|leaky|sliding)\z/;
    my $self = bless {
        rate       => _number($rate, 'Rate'),
        capacity   => _number($capacity, 'Capacity'),
        algorithm  => $algorithm,
        history    => _integer($opt{history} // 0, 'History', 1),
        max_events => _integer($opt{max_events} // 100000, 'Event limit'),
        clock      => $opt{clock} // \&_now,
        sleeper    => $opt{sleeper} // sub { sleep($_[0]) },
    }, $class;
    for my $key (qw(clock sleeper)) {
        croak "$key must be a code reference" unless ref($self->{$key}) eq 'CODE';
    }
    $self->{created_at} = $self->{clock}->();
    return $self->reset;
}

sub reset {
    my ($self) = @_;
    my $now = $self->{clock}->();
    $self->{since} = $now;
    $self->{policy} = RateLimiter::Policy->new(
        algorithm => $self->{algorithm}, rate => $self->{rate},
        capacity => $self->{capacity}, max_events => $self->{max_events}, last => $now,
    );
    $self->{recent} = [];
    $self->{stats} = {map { $_ => 0 } qw(
        total_checks total_grants total_denied total_wait_loops total_wait_successes
        total_timeouts total_cancellations total_tokens_granted total_wait_seconds
        max_wait_seconds
    )};
    return $self;
}

sub _validate_count {
    my ($self, $count) = @_;
    $count = _number($count, 'Count');
    croak "Count ($count) exceeds bucket capacity ($self->{capacity})" if $count > $self->{capacity};
    return $count;
}

sub get_rate     { $_[0]->{rate} }
sub get_capacity { $_[0]->{capacity} }

sub get_available_tokens_raw {
    my ($self) = @_;
    $self->{policy}->advance($self->{clock}->());
    return $self->{policy}->available;
}

sub get_available_tokens     { int($_[0]->get_available_tokens_raw) }
sub get_available_tokens_int { $_[0]->get_available_tokens }
sub get_available_percentage { $_[0]->get_available_tokens_raw / $_[0]->get_capacity }
sub is_full                  { $_[0]->get_available_tokens_raw >= $_[0]->get_capacity ? 1 : 0 }

sub get_wait_time {
    my ($self, $count) = @_;
    $count = $self->_validate_count($count // 1);
    my $now = $self->{clock}->();
    $self->{policy}->advance($now);
    return $self->{policy}->delay($count, $now);
}

# Account for one completed request, regardless of how many retries it needed.
sub _finish {
    my ($self, $status, $count, $elapsed, $loops) = @_;
    my $stats = $self->{stats};
    my $allowed = $status eq 'granted' ? 1 : 0;
    $stats->{total_checks}++;
    $stats->{total_wait_loops} += $loops;
    $stats->{total_wait_seconds} += $elapsed;
    $stats->{max_wait_seconds} = $elapsed if $elapsed > $stats->{max_wait_seconds};

    if ($allowed) {
        $stats->{total_grants}++;
        $stats->{total_tokens_granted} += $count;
        $stats->{total_wait_successes}++ if $loops;
    } else {
        $stats->{total_denied}++;
        $stats->{total_timeouts}++ if $status eq 'timeout';
        $stats->{total_cancellations}++ if $status eq 'cancelled';
    }

    my $result = {
        status => $status, allowed => $allowed, tokens => $count,
        wait_seconds => $elapsed, available_tokens => $self->{policy}->available,
        retry_after_seconds => $allowed ? 0 : $self->get_wait_time($count),
    };
    if ($self->{history}) {
        push @{$self->{recent}}, {%$result};
        shift @{$self->{recent}} if @{$self->{recent}} > $self->{history};
    }
    return $result;
}

sub request {
    my ($self, $count, %opt) = @_;
    $count = $self->_validate_count($count // 1);
    for my $key (keys %opt) {
        croak "Unknown request option: $key" unless $key =~ /\A(?:wait|timeout|cancel)\z/;
    }
    my $cancel = $opt{cancel};
    croak 'Cancellation callback must be a code reference' if defined($cancel) && ref($cancel) ne 'CODE';
    my $timeout = $opt{timeout};
    $timeout = _number($timeout, 'Max wait', 1) if defined $timeout;
    my $start = $self->{clock}->();
    my $loops = 0;
    my $policy = $self->{policy};

    while (1) {
        my $cancelled = $cancel && $cancel->();
        my $now = $self->{clock}->();
        my $elapsed = $now - $start;
        $policy->advance($now);
        my $waited = $opt{wait} ? $elapsed : 0;
        return $self->_finish('cancelled', $count, $waited, $loops) if $cancelled;

        # A zero timeout permits exactly one immediate attempt. After sleep,
        # check the deadline before spending any newly replenished tokens.
        if (defined($timeout) && $timeout > 0 && $now >= $start + $timeout) {
            return $self->_finish('timeout', $count, $waited, $loops);
        }
        if ($policy->available >= $count) {
            $policy->grant($count, $now);
            return $self->_finish('granted', $count, $waited, $loops);
        }
        return $self->_finish('denied', $count, 0, 0) unless $opt{wait};
        if (defined($timeout) && $timeout == 0) {
            return $self->_finish('timeout', $count, $elapsed, $loops);
        }

        my $delay = $policy->delay($count, $now);
        $delay = 0.0001 if $delay < 0.0001;
        $delay = 0.05 if $cancel && $delay > 0.05;
        if (defined $timeout) {
            my $remaining = $start + $timeout - $now;
            $delay = $remaining if $delay > $remaining;
        }
        $self->{sleeper}->($delay);
        $loops++;
    }
}

sub consume        { $_[0]->request($_[1])->{allowed} }
sub allow_request  { $_[0]->consume(1) }
sub allow_requests { $_[0]->consume($_[0]->_validate_count($_[1])) }

sub wait_for_tokens {
    my ($self, $count, $timeout, $cancel) = @_;
    return $self->request($count, wait => 1, timeout => $timeout, cancel => $cancel)->{allowed};
}

sub wait_and_consume { $_[0]->wait_for_tokens($_[1]) }

sub get_history {
    my ($self) = @_;
    return [map { +{%$_} } @{$self->{recent}}];
}

sub reconfigure {
    my ($self, %opt) = @_;
    croak 'Unknown configuration option' if grep { $_ ne 'rate' && $_ ne 'capacity' } keys %opt;
    my $rate = exists $opt{rate} ? _number($opt{rate}, 'Rate') : $self->{rate};
    my $cap = exists $opt{capacity} ? _number($opt{capacity}, 'Capacity') : $self->{capacity};
    $self->{policy}->advance($self->{clock}->());
    $self->{policy}->reconfigure($rate, $cap);
    $self->{rate} = $rate;
    $self->{capacity} = $cap;
    return $self;
}

sub get_statistics {
    my ($self) = @_;
    my $now = $self->{clock}->();
    my $duration = $now - $self->{since};
    $self->{policy}->advance($now);
    my $tokens = $self->{policy}->available;
    my %stats = %{$self->{stats}};
    return {
        %stats, algorithm => $self->{algorithm}, rate => $self->{rate},
        capacity => $self->{capacity}, tokens => $tokens, available_tokens_int => int($tokens),
        created_at => $self->{created_at}, uptime => $now - $self->{created_at},
        grants_per_second => $duration > 0 ? $stats{total_grants} / $duration : 0,
        mean_wait_seconds => $stats{total_wait_seconds} / ($stats{total_checks} || 1),
    };
}

sub as_string {
    my ($self) = @_;
    return sprintf 'RateLimiter(rate=%.3f, capacity=%.3f, tokens=%.3f)',
        $self->{rate}, $self->{capacity}, $self->get_available_tokens_raw;
}

1;

=head1 NAME

RateLimiter - process-local rate limiting with a monotonic clock

=head1 SYNOPSIS

    use RateLimiter;
    my $limit = RateLimiter->new(5, 10, history => 20);
    if ($limit->consume(1)) {
        print "Granted\n";
    }
    my $result = $limit->request(2, wait => 1, timeout => 0.5);

=head1 METHODS

=head2 new($rate, $capacity, %options)

Rate is the sustained token budget per second. Capacity is the maximum
request cost and initial burst. Both must be positive finite numbers.
C<algorithm> accepts C<token>, C<leaky> or C<sliding>. C<history> limits
retained results. C<max_events> limits outstanding sliding-window entries.
C<clock> and C<sleeper> accept callbacks for controlled tests. The clock
returns monotonic seconds and the sleeper receives a duration in seconds.

=head2 request($cost, wait => 1, timeout => $seconds, cancel => $callback)

Return a hash reference with C<allowed>, C<status>, C<tokens>,
C<wait_seconds>, C<available_tokens> and C<retry_after_seconds>.
Waiting is off by default. A positive timeout excludes its deadline.
A zero timeout allows an immediate attempt. Cancellation runs before a grant.

=head2 consume($cost), allow_request(), allow_requests($cost)

Return a boolean without blocking. The default cost for consume is one.

=head2 wait_for_tokens($cost, $timeout, $cancel), wait_and_consume($cost)

Wait and spend the requested tokens on success. Return a boolean.
The shorter form has no timeout or cancellation callback.

=head2 get_wait_time($cost)

Return the estimated delay in seconds assuming no competing consumption.

=head2 get_available_tokens_raw(), get_available_tokens(), get_available_tokens_int()

Return remaining credit. The last two methods truncate to whole tokens.

=head2 get_available_percentage(), is_full(), get_capacity(), get_rate()

The percentage method returns a fraction from zero to one for compatibility.

=head2 get_statistics(), get_history(), as_string()

Return a statistics copy, recent results in chronological order or a short
human-readable description. History defaults to disabled.

=head2 reset(), reconfigure(rate => $rate, capacity => $capacity)

Reset clears statistics, history and outstanding work. Reconfigure preserves
statistics. Reset an active sliding window before changing its limits.

=head1 SCOPE

Each object has independent in-memory state. Calls must be serialized.

=cut
