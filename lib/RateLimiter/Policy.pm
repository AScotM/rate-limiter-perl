package RateLimiter::Policy;

use strict;
use warnings;
use Carp qw(croak);

# All three policies expose remaining capacity in tokens. The leaky bucket
# stores outstanding work, while the token bucket stores available credit.
sub new {
    my ($class, %args) = @_;
    my $self = bless {
        %args,
        events => [],
        used   => 0,
    }, $class;

    $self->{balance} = $args{algorithm} eq 'leaky' ? 0 : $args{capacity};
    return $self;
}

sub advance {
    my ($self, $now) = @_;
    my $elapsed = $now - $self->{last};
    return if $elapsed <= 0;
    $self->{last} = $now;

    if ($self->{algorithm} eq 'sliding') {
        my $events = $self->{events};
        while (@$events && $events->[0][0] <= $now) {
            my $expired = shift @$events;
            $self->{used} -= $expired->[1];
        }
        $self->{used} = 0 unless @$events;
        return;
    }

    my $amount = $elapsed * $self->{rate};
    if ($self->{algorithm} eq 'leaky') {
        $self->{balance} -= $amount;
        $self->{balance} = 0 if $self->{balance} < 0;
    } else {
        $self->{balance} += $amount;
        $self->{balance} = $self->{capacity} if $self->{balance} > $self->{capacity};
    }
}

sub available {
    my ($self) = @_;
    return $self->{capacity} - $self->{used} if $self->{algorithm} eq 'sliding';
    return $self->{capacity} - $self->{balance} if $self->{algorithm} eq 'leaky';
    return $self->{balance};
}

sub delay {
    my ($self, $count, $now) = @_;
    my $needed = $count - $self->available;
    return 0 if $needed <= 0;
    return $needed / $self->{rate} unless $self->{algorithm} eq 'sliding';

    # Each grant expires independently. Find the first expiry that releases
    # enough capacity for the entire request.
    for my $event (@{$self->{events}}) {
        $needed -= $event->[1];
        return $event->[0] - $now if $needed <= 0;
    }
    return $self->{events}[-1][0] - $now;
}

sub grant {
    my ($self, $count, $now) = @_;
    if ($self->{algorithm} eq 'sliding') {
        my $events = $self->{events};
        my $expiry = $now + $self->{capacity} / $self->{rate};
        if (@$events && $events->[-1][0] == $expiry) {
            $events->[-1][1] += $count;
        } else {
            croak 'Sliding window event limit reached' if @$events >= $self->{max_events};
            push @$events, [$expiry, $count];
        }
        $self->{used} += $count;
    } elsif ($self->{algorithm} eq 'leaky') {
        $self->{balance} += $count;
    } else {
        $self->{balance} -= $count;
    }
}

sub reconfigure {
    my ($self, $rate, $capacity) = @_;
    croak 'Reset the active sliding window before changing its limits'
        if @{$self->{events}} && ($capacity != $self->{capacity} || $rate != $self->{rate});

    $self->{rate} = $rate;
    $self->{capacity} = $capacity;
    $self->{balance} = $capacity if $self->{balance} > $capacity;
}

1;
