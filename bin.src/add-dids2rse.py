#!/usr/bin/env python3
# Written by Andrew Hanushevsky with assistance from Claude Opus 5.5.
"""
In-place register existing files on an RSE into Rucio and attach them to a
dataset (batched version).

Usage:
    find /storage/base/scope1 -type f | \\
        add-dids2rse.py --base /storage/base --rse MY_RSE \\
                        --dataset scope1:my_dataset

For each absolute path (or URL) read from STDIN:
  * reject it unless it starts with the storage base path or url
  * strip the base path -> relative path; 1st directory is the Rucio scope,
    unless it is "user" in which case the cope is "user,<2nd directory?". The
    rest is the file name. Reject the path/url if is uses an undefined scope.
  * build the WebDAV URL from the RSE's protocol host/port/prefix +
    relative path for absolute paths or the specified URL is used unless
    the --remap option is specified; in which case it it is rebuilt.
  * stat the URL and fetch its size and Adler32 checksum (via gfal2)

Verified files are buffered and, every --batch-size files, registered
in place with a single ReplicaClient.add_replicas call and attached with a
single add_files_to_dataset call. If a batch call fails, that batch is
retried file by file to isolate the bad ones. The rejected files can be
optionally written to a file using the --outerr option. Files that fail
to be registered or added to the dataset are not written the outerr.

To first verify all the files before attempting to register them,
first run the script using the --dry-run option failures will be
displayed but nothing will be registered.
"""

import argparse
import atexit
import sys

try:
    import gfal2
    gfal_ok = True
except:  # noqa: E722
    gfal_ok = False

try:
    from rucio.client import Client
    from rucio.common.exception import DataIdentifierAlreadyExists
    rucio_ok = True
except:  # noqa: E722
    rucio_ok = False

from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

WEBDAV_SCHEMES = ("davs", "https", "dav", "http")

pyname = Path(__file__).stem + ':'


def e_msg(msg, xit=False):
    print(pyname, msg, file=sys.stderr)
    if xit:
        sys.exit(1)


def reject(path, msg):
    e_msg("REJECT %s: %s" % (path, msg))
    if reject.errfd is not None:
        reject.errfd.write(path + "\n")


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__,
             formatter_class=argparse.RawDescriptionHelpFormatter)  # noqa: E128, E501
    parser.add_argument("--base", required=True,
           help="Storage base absolute path or webDAV URL")  # noqa: E128
    parser.add_argument("--rse", required=True,
           help="RSE name where DID's are to be added")  # noqa: E128
    parser.add_argument("--dataset", required=True,
           help="Rucio dataset DID, as scope:name")  # noqa: E128
    parser.add_argument("--batch-size", type=int, default=500,
           help="Files per Rucio call (default: 500)")  # noqa: E128
    parser.add_argument("--dry-run", action="store_true",
           help="Verify files but do not register anything in Rucio")  # noqa: E128, E501
    parser.add_argument("--nogfal", action="store_true",
           help="Skip getting checksum and size via gfal (uses 0 for both)")  # noqa: E128, E501
    parser.add_argument("--norucio", action="store_true",
           help="Verify files but do not use Rucio in any way")  # noqa: E128
    parser.add_argument("--outerr", default="",
           help="Path to the file to hold rejected input paths")  # noqa: E128
    parser.add_argument("--useurl", action="store_true",
           help="Use URL as is for RSE file location")  # noqa: E128
    parser.add_argument("--vvv", action="store_true",
           help="Display processing information details")  # noqa: E128
    return parser.parse_args()


def urlspec(url):
    xurl = urlsplit(url)

    # Make sure we have atleast the minimum needed
    #
    if not xurl.scheme or not xurl.netloc:
        raise ValueError("Invalid URL")

    if xurl.scheme not in WEBDAV_SCHEMES:
        raise ValueError("Unsupported URL protocol")

    return urlunsplit((xurl.scheme, xurl.netloc, "", "", "")), xurl.path


def get_webdav_base_url(client, rse):
    """Return scheme://host:port/prefix for the RSE's preferred
       WebDAV protocol."""
    protocols = [p for p in client.get_protocols(rse)
                 if p["scheme"] in WEBDAV_SCHEMES]
    if not protocols:
        raise RuntimeError("RSE %s has no WebDAV protocol (%s)"
                           % (rse, ", ".join(WEBDAV_SCHEMES)))

    def read_priority(p):
        prio = (p.get("domains") or {}).get("wan", {}).get("read") or 0
        return prio if prio > 0 else sys.maxsize

    proto = sorted(protocols, key=read_priority)[0]
    prefix = proto.get("prefix", "/")
    if prefix[0] != '/':
        prefix = '/' + prefix
    prefix = prefix.rstrip("/") + "/"
    return "%s://%s:%s%s" % (proto["scheme"], proto["hostname"], proto["port"],
                             prefix)


def ensure_dataset(client, scope, name, dry_run):
    try:
        if dry_run:
            e_msg("DRY-RUN: would create dataset %s:%s (if needed)"
                  % (scope, name))
            return
        client.add_dataset(scope=scope, name=name)
        client.set_metadata(scope=scope, name=name, key="is_new", value=None)
        e_msg("Created dataset %s:%s (is_new set to NULL)" % (scope, name))
    except DataIdentifierAlreadyExists:
        e_msg("Dataset %s:%s already exists" % (scope, name))


def run_batched(func, items, what):
    """Call func(items); on failure retry one item at a time.
       Return the items that succeeded."""
    try:
        func(items)
        return items
    except Exception as e:
        e_msg("Batch %s of %d files failed (%s); retrying one by one"
              % (what, len(items), e))

    ok = []
    for item in items:
        try:
            func([item])
            ok.append(item)
        except Exception as e:
            e_msg("FAILED %s %s:%s: %s"
                  % (what, item["scope"], item["name"], e))
    return ok


def register_batch(client, rse, ds_scope, ds_name, replicas):
    """Register replicas and attach them to the dataset.
       Return the number fully done."""
    added = run_batched(lambda files: client.add_replicas(rse=rse,
                        files=files), replicas, "add_replicas")
    dids = [{"scope": r["scope"], "name": r["name"]} for r in added]
    if not dids:
        return 0
    attached = run_batched(
        lambda files: client.add_files_to_dataset(
            scope=ds_scope, name=ds_name, files=files, rse=rse),
        dids, "attach")
    e_msg("Batch done: %d/%d registered, %d attached to %s:%s"
          % (len(added), len(replicas), len(attached), ds_scope, ds_name))
    return len(attached)


def main():
    args = parse_args()

    if ":" not in args.dataset:
        e_msg("--dataset must be given as scope:name", xit=True)
    ds_scope, ds_name = args.dataset.split(":", 1)

    if args.batch_size < 1:
        e_msg("--batch-size must be >= 1", xit=True)

    if not args.norucio:
        if not rucio_ok:
            e_msg("rucio module not found; use --norucio to bypass", xit=True)
        client = Client()
    else:
        args.dry_run = True

    if not args.nogfal:
        if not gfal_ok:
            e_msg("gfal2 module not found; use --nogfal to bypass", xit=True)
        ctx = gfal2.creat_context()
    else:
        args.dry_run = True

    # If the base does not start with a slash, then is must be a url.
    # All subsequent files on stdin must start with this url and hence
    # become the 'base'. These files are effectively the true pfns.
    # Otherwse, subsequent files on stdin are absolute paths and must also
    # start with the "base". However, the pfn corresponds to the RSE registry
    # entry, followe by the "base" this is done to use consistent logic when
    # processing the input files.
    #
    base = args.base.rstrip("/") + "/"
    if not base.startswith("/"):
        try:
            webdav_base, base = urlspec(base)
            webdav_base = webdav_base + base
            base = webdav_base
            if not args.norucio:
                rse_base = get_webdav_base_url(client, args.rse)
                if rse_base != webdav_base:
                    if args.useurl:
                        e_msg("Warning: RSE %s URL base '%s' differs "
                              "from base URL '%s'; --useurl overrides RSE"
                              % (args.rse, rse_base, webdav_base))
                    else:
                        webdav_base = rse_base
                else:
                    e_msg("--norucio has disabled RSE URL verification!")
        except ValueError as e:
            e_msg(e, xit=True)
    else:
        if args.norucio:
            webdav_base = "https://%s%s" % (args.rse, base)
        else:
            webdav_base = get_webdav_base_url(client, args.rse)

    e_msg("Using WebDAV base URL %s" % webdav_base)

    if not args.norucio:
        known_scopes = set(client.list_scopes())
        ensure_dataset(client, ds_scope, ds_name, args.dry_run)
    elif args.vvv:
        e_msg("--norucio has disabled scope verification!")

    if args.outerr:
        try:
            oef = open(args.outerr, "w", encoding="utf-8")
            atexit.register(oef.close)
            reject.errfd = oef
        except Exception as e:
            e_msg("Unable to open '%s'; %s" % (args.outerr, e), xit=True)
    else:
        reject.errfd = None

    n_in = n_ok = 0
    pending = []

    def flush():
        nonlocal n_ok
        if not pending:
            return
        if args.dry_run:
            e_msg("DRY-RUN: would register and attach a batch of %d files"
                  % len(pending))
            n_ok += len(pending)
            if args.vvv:
                print(pending)
        else:
            n_ok += register_batch(client, args.rse, ds_scope, ds_name,
                                   pending)
        pending.clear()

    for line in sys.stdin:
        path = line.strip()
        if not path:
            continue
        n_in += 1
        if args.vvv:
            print("Checking '%s'" % path)

        if not path.startswith(base):
            reject(path, "does not start with storage base %s" % base)
            continue

        relpath = path[len(base):].lstrip("/")
        if "/" not in relpath:
            reject(path, "relative path has no scope directory")
            continue
        scope, name = relpath.split("/", 1)
        if scope == "user":
            if "/" not in name:
                reject(path, "relative path has no user scope directory")
                continue
            uname, name = name.split("/", 1)
            scope += '.' + uname

        name = name.lstrip("/")
        if not args.norucio and scope not in known_scopes:
            reject(path, "scope %s does not exist in Rucio" % scope)
            continue

        url = webdav_base + relpath
        try:
            if args.nogfal:
                size = 0
                adler32 = '00000000'
                e_msg("No gfal: gfal-sum %s ADLER32" % url)
            else:
                size = ctx.stat(url).st_size
                adler32 = ctx.checksum(url, "ADLER32").lower().zfill(8)
        except gfal2.GError as e:
            reject(path, "cannot access %s: %s" % (url, e))
            continue

        pending.append({"scope": scope, "name": name, "bytes": size,
                       "adler32": adler32, "pfn": url})
        if len(pending) >= args.batch_size:
            flush()

    flush()

    n_bad = n_in - n_ok
    print("%d of %d files registered and attached, %d rejected/failed"
          % (n_ok, n_in, n_bad))
    sys.exit(1 if n_bad else 0)


if __name__ == "__main__":
    main()
