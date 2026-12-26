#!/usr/bin/env python3
"""Remove explicitly selected baseline apps after confirmation."""

import argparse
import re
import subprocess


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("apps", nargs="+", help="Exact app names, e.g. baseline-ring-1")
    args = parser.parse_args()

    for app in args.apps:
        if not re.fullmatch(r"baseline-ring-[1-9][0-9]*", app):
            parser.error("Expected an exact baseline-ring-N app name")
        subprocess.run(["flyctl", "apps", "destroy", app], check=True)


if __name__ == "__main__":
    main()
