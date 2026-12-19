#!/usr/bin/env perl
use strict;
use warnings;
use FindBin qw($Bin);
use lib "$Bin/lib";
use Getopt::Long qw(GetOptions Configure);
use JSON::PP;
use Time::HiRes qw(sleep);
use RateLimiter;
use RateLimiter::Pool;

sub usage {
    print <<'HELP';
Usage: perl main.pl [options]
  --algorithm NAME    token (default), leaky or sliding
  --rate N            Tokens per second, default 5
  --capacity N        Burst capacity, default 10
  --requests N        Total demo requests, default 12
  --tokens N          Cost of each request, default 1
  --client ID         Repeat to alternate among independent clients
  --wait              Block until the request is granted or times out
  --timeout SEC       Maximum wait per request, requires --wait
  --delay SEC         Pause between demonstration requests
  --history N         Keep the latest N results per client, default 0
  --format NAME       text, json, csv or prometheus
  --json              Alias for --format json
  --test              Run the test suite
  --version           Show the version
  --help              Show this help
HELP
}

sub options {
    Configure(qw(no_auto_abbrev no_ignore_case));
    my %opt = (
        algorithm => 'token', rate => 5, capacity => 10, requests => 12,
        tokens => 1, delay => 0, history => 0, format => 'text', clients => [],
    );
    GetOptions(
        'algorithm=s' => \$opt{algorithm}, 'rate=f' => \$opt{rate},
        'capacity=f' => \$opt{capacity}, 'requests=i' => \$opt{requests},
        'tokens=f' => \$opt{tokens}, 'client=s@' => $opt{clients},
        'delay=f' => \$opt{delay}, 'history=i' => \$opt{history},
        'wait!' => \$opt{wait}, 'timeout=f' => \$opt{timeout},
        'format=s' => \$opt{format}, 'json!' => \$opt{json},
        'help!' => \$opt{help}, 'test!' => \$opt{test}, 'version' => \$opt{version},
    ) or die "Invalid arguments\n";
    die "Unexpected argument: $ARGV[0]\n" if @ARGV;
    return %opt if $opt{help} || $opt{version} || $opt{test};

    $opt{format} = 'json' if $opt{json};
    die "Unknown output format\n" unless $opt{format} =~ /\A(?:text|csv|json|prometheus)\z/;
    RateLimiter::_integer($opt{requests}, 'Requests', 1);
    RateLimiter::_number($opt{delay}, 'Delay', 1);
    if (defined $opt{timeout}) {
        die "--timeout requires --wait\n" unless $opt{wait};
        RateLimiter::_number($opt{timeout}, 'Timeout', 1);
    }
    push @{$opt{clients}}, 'default' unless @{$opt{clients}};
    my %seen;
    for my $id (@{$opt{clients}}) {
        die "Use a client ID of 1-64 letters, digits, dots, underscores or hyphens\n"
            unless $id =~ /\A[A-Za-z0-9_][A-Za-z0-9_.-]{0,63}\z/;
        die "Duplicate client ID\n" if $seen{$id}++;
    }
    return %opt;
}

sub metrics {
    my ($stats) = @_;
    for my $field (qw(total_checks total_grants total_denied total_timeouts
                      total_cancellations total_tokens_granted total_wait_seconds
                      tokens grants_per_second mean_wait_seconds max_wait_seconds)) {
        my $name = "rate_limiter_$field";
        my $type = $field =~ /^total_/ ? 'counter' : 'gauge';
        print "# TYPE $name $type\n";
        for my $client (sort keys %$stats) {
            my $row = $stats->{$client};
            printf qq{%s{client="%s",algorithm="%s"} %.12g\n},
                $name, $client, $row->{algorithm}, $row->{$field};
        }
    }
}

sub demo {
    my (%opt) = @_;
    my $pool = RateLimiter::Pool->new($opt{rate}, $opt{capacity},
        algorithm => $opt{algorithm}, history => $opt{history});
    my @clients = @{$opt{clients}};
    my %limits = map { $_ => $pool->for_client($_) } @clients;
    $limits{$clients[0]}->_validate_count($opt{tokens});

    my $format = $opt{format};
    my $json = JSON::PP->new->canonical;
    my @columns = qw(request client status allowed tokens available_tokens wait_seconds retry_after_seconds);
    print join(',', @columns), "\n" if $format eq 'csv';
    print '{"results":[' if $format eq 'json';

    # Stream each result as it completes, even for large JSON demonstrations.
    for my $i (1 .. $opt{requests}) {
        my $id = $clients[($i - 1) % @clients];
        my $row = $limits{$id}->request($opt{tokens}, wait => $opt{wait}, timeout => $opt{timeout});
        $row->{request} = $i;
        $row->{client} = $id;
        if ($format eq 'json') {
            $row->{allowed} = $row->{allowed} ? JSON::PP::true : JSON::PP::false;
            print ',' if $i > 1;
            print $json->encode($row);
        } elsif ($format eq 'csv') {
            print join(',', @{$row}{@columns}), "\n";
        } elsif ($format eq 'text') {
            printf "Request %d [%s] %-10s available %.3f  waited %.6fs  retry %.6fs\n",
                $i, $id, @{$row}{qw(status available_tokens wait_seconds retry_after_seconds)};
        }
        sleep($opt{delay}) if $opt{delay} && $i < $opt{requests};
    }

    my %stats = map { $_ => $limits{$_}->get_statistics } @clients;
    if ($format eq 'json') {
        my $summary = @clients == 1 ? $stats{$clients[0]} : \%stats;
        print '],"statistics":', $json->encode($summary);
        if ($opt{history}) {
            my %recent = map { $_ => $limits{$_}->get_history } @clients;
            print ',"history":', $json->encode(\%recent);
        }
        print "}\n";
    } elsif ($format eq 'prometheus') {
        metrics(\%stats);
    } elsif ($format eq 'text') {
        for my $id (@clients) {
            print "\nStatistics [$id]\n";
            printf "  %-24s %s\n", $_, $stats{$id}{$_} for sort keys %{$stats{$id}};
        }
    }
}

sub main {
    my %opt = options();
    if ($opt{help}) { usage(); return }
    if ($opt{version}) { print "RateLimiter $RateLimiter::VERSION\n"; return }
    if ($opt{test}) {
        require Test::Harness;
        opendir my $dir, "$Bin/t" or die "Cannot open tests: $!";
        my @tests = sort grep { /\.t\z/ } readdir $dir;
        Test::Harness::runtests(map { "$Bin/t/$_" } @tests);
        return;
    }
    demo(%opt);
}

unless (caller) {
    eval { main(); close STDOUT or die "Output failed: $!\n"; 1 } or do {
        warn "Error: $@";
        exit 1;
    };
}

1;
