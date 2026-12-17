"""Публикация проверенных календарных версий."""
import sys

from check_calendar_quality import main

if __name__ == "__main__":
    sys.exit(main(publication=True))
