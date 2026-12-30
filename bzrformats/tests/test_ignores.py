# This program is free software; you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation; either version 2 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program; if not, write to the Free Software
# Foundation, Inc., 51 Franklin Street, Fifth Floor, Boston, MA 02110-1301 USA

"""Tests for ignore file parsing."""

from io import BytesIO

from ..ignores import parse_ignore_file
from . import TestCase


class TestParseIgnoreFile(TestCase):
    """Tests for parse_ignore_file."""

    def parse(self, *args, **kwargs):
        """Parse a file with one invalid line, returning patterns and warnings."""
        with self.assertLogs(level="WARNING") as logs:
            patterns = parse_ignore_file(BytesIO(b"a\nb\x80\nc\n"), *args, **kwargs)
        return patterns, [record.getMessage() for record in logs.records]

    def test_default_filename(self):
        """Warnings name .bzrignore by default."""
        self.assertEqual(
            (
                {"a", "c"},
                [".bzrignore: On Line #2, malformed utf8 character. Ignoring line."],
            ),
            self.parse(),
        )

    def test_filename(self):
        """Warnings name the given file."""
        self.assertEqual(
            (
                {"a", "c"},
                ["ignore: On Line #2, malformed utf8 character. Ignoring line."],
            ),
            self.parse(filename="ignore"),
        )
