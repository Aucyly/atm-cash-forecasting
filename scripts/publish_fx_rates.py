"""Публикация проверенных версий курсов."""
import sys

from check_fx_quality import main

if __name__ == "__main__":
    sys.exit(main(publication=True))
