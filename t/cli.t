use strict;
use warnings;
use FindBin qw($Bin);
use Test::More;
use JSON::PP qw(decode_json);

sub run {
    open my $pipe, '-|', $^X, "$Bin/../main.pl", @_ or die $!;
    local $/;
    my $text = <$pipe>;
    close $pipe or die "CLI failed: $?";
    return $text;
}

my $data = decode_json(run(qw(--capacity 1 --rate 0.001 --requests 3 --json --history 1)));
is($data->{statistics}{total_grants}, 1, 'burst');
is($data->{statistics}{total_denied}, 2, 'denials');
is(scalar @{$data->{history}{default}}, 1, 'limited history');
is(scalar @{$data->{results}}, 3, 'all results streamed');
my $empty = decode_json(run(qw(--requests 0 --json)));
is_deeply($empty->{results}, [], 'empty demonstration');
my $csv = run(qw(--format csv --client a --client b --requests 2));
like($csv, qr/^1,a,granted,1,/m, 'CSV client a');
like($csv, qr/^2,b,granted,1,/m, 'CSV client b');
like(run(qw(--format prometheus --requests 1)), qr/^rate_limiter_total_grants\{.*\} 1$/m, 'metrics');
like(run('--help'), qr/--algorithm/, 'help');
done_testing;
