import argparse

from leasequeue import __version__


def main():
    parser = argparse.ArgumentParser(prog="leasequeue")
    parser.add_argument("--version", action="version", version=__version__)
    parser.parse_args()


if __name__ == "__main__":
    main()
