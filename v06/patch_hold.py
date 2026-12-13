#!/usr/bin/env python3
"""Conservative optional patch for the observed-fill holding clock in Paper only."""
import argparse
from pathlib import Path
import re
import shutil
import sys
import tempfile
import os

OLD=r'\bopened\s*:\s*o\.sent\b(?=\s*[,}])'
NEW='opened: if broker.live { o.sent } else { Instant::now() }'


def transform(s):
    if 'v0.4 RC: live disabled pending VPS validation' not in s:
        raise ValueError('not the known paper-only v0.4 source')
    if NEW in s: return s,False
    start=s.find('async fn trade_loop(')
    if start<0: raise ValueError('trade_loop not found')
    terminal=s.find('if let Some(o) = broker.take_terminal()',start)
    if terminal<0: raise ValueError('terminal handling not found')
    matches=list(re.finditer(OLD,s))
    if len(matches)!=1 or matches[0].start()<terminal:
        raise ValueError('exact opened: o.sent assignment not recognized; inspect opened/Pos code')
    m=matches[0]
    # Guard the replacement to a nearby position constructor in the terminal branch.
    near=s[max(terminal,m.start()-350):m.start()]
    if not re.search(r'\b(?:Pos|Position)\s*\{',near):
        raise ValueError('position constructor not recognized; no changes made')
    return s[:m.start()]+NEW+s[m.end():],True


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--project',type=Path,default=Path(__file__).resolve().parent)
    p.add_argument('--apply',action='store_true')
    args=p.parse_args(); root=args.project.resolve(); path=root/'src/main.rs'
    try:
        source=path.read_text(); out,changed=transform(source)
        if not changed: print('Already patched. No changes.');return 0
        if not args.apply:
            print('Recognized exact holding-clock assignment. Use --apply to patch Paper only.');return 0
        backup=root/'main.rs.before-v05-hold'
        if backup.exists(): raise ValueError(f'backup already exists: {backup}')
        shutil.copy2(path,backup)
        # Invalidate old build certificate before replacing source.
        (root/'.v04-build-ok').unlink(missing_ok=True)
        fd,name=tempfile.mkstemp(prefix='.main-',dir=path.parent)
        try:
            with os.fdopen(fd,'w') as f: f.write(out)
            os.chmod(name,path.stat().st_mode & 0o777)
            os.replace(name,path)
        finally:
            if os.path.exists(name): os.unlink(name)
        print('Patched paper holding clock at terminal BUY observation; Live unchanged. Run bash build-and-check.sh.')
        return 0
    except (OSError,ValueError) as e:
        print(f'HOLD PATCH STOP: {e}',file=sys.stderr)
        if path.is_file():
            lines=path.read_text().splitlines()
            for i,line in enumerate(lines,1):
                if 'opened:' in line or 'struct Pos' in line: print(f'{i}: {line}',file=sys.stderr)
        return 2

if __name__=='__main__': sys.exit(main())
