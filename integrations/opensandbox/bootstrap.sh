# Run inside the project as the normal Box user, never as the Agent Pod user.
set -eu
umask 077
dir="$HOME/.local/share/cellbox-execd"
mkdir -p "$dir"
bin="$dir/execd-$1"
exec 9>"$dir/lock"
flock 9
if [ ! -x "$bin" ]; then
    if [ "$2" = probe ]; then echo install; exit 0; fi
    tmp=$(mktemp "$dir/.install.XXXXXX")
    trap 'rm -f "$tmp"' EXIT
    gzip -dc > "$tmp"
    echo "$1  $tmp" | sha256sum -c - >/dev/null
    chmod 700 "$tmp"
    mv "$tmp" "$bin"
elif [ "$2" = install ]; then
    cat >/dev/null
fi
if [ ! -s "$dir/pid" ] || [ "$(readlink "/proc/$(cat "$dir/pid")/exe" || :)" != "$bin" ]; then
    head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n' > "$dir/token"
    EXECD_ACCESS_TOKEN=$(cat "$dir/token")
    [ "${#EXECD_ACCESS_TOKEN}" = 64 ]
    export EXECD_ACCESS_TOKEN
    setsid "$bin" -port 44772 -log-level 3 9>&- </dev/null >"$dir/log" 2>&1 &
    echo "$!" > "$dir/pid"
fi
cat "$dir/token"
