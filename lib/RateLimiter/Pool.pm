package RateLimiter::Pool;

use strict;
use warnings;
use Carp qw(croak);
use RateLimiter;

sub new {
    my ($class, $rate, $capacity, %options) = @_;
    my $max = RateLimiter::_integer(delete($options{max_clients}) // 1000, 'Client limit');
    RateLimiter->new($rate, $capacity, %options); # Validate before the first request.
    return bless {
        max => $max, clients => {}, args => [$rate, $capacity, %options],
    }, $class;
}

sub for_client {
    my ($self, $key) = @_;
    croak 'Invalid client key' unless defined($key) && !ref($key) && length($key);
    my $clients = $self->{clients};
    return $clients->{$key} if exists $clients->{$key};

    # Automatic eviction would give returning clients a fresh burst.
    croak 'Client limit reached' if keys(%$clients) >= $self->{max};
    return $clients->{$key} = RateLimiter->new(@{$self->{args}});
}

sub remove_client {
    my ($self, $key) = @_;
    return delete $self->{clients}{$key};
}

1;
