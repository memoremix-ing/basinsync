#!/usr/bin/env python3
"""mutants.py puts each mutant in the innermost function that has all of its edits."""
import unittest

from mutants import functions, home, switched

SOURCE = """fn outer(x: [u8; 3]) -> u8 {
    let y = '{'; /* { */ "}"; r#"}"}"#; // }
    fn inner() { one() }
    two()
}
const fn fixed() -> u8 { three() }
trait T { fn none(&self); }
"""


class Switching(unittest.TestCase):
    def place(self, *edits):
        return home(SOURCE, functions(SOURCE), list(edits))

    def body(self, *edits):
        place = self.place(*edits)
        return place and SOURCE[place[0]:place[1]]

    def test_the_innermost_body_with_every_edit(self):
        self.assertEqual(self.body(("one()", "1")), "{ one() }")
        self.assertTrue(self.body(("two()", "2")).endswith("two()\n}"))
        self.assertEqual(self.body(("one()", "1"), ("two()", "2")), self.body(("two()", "2")))

    def test_what_no_body_can_switch(self):
        self.assertIsNone(self.place(("three()", "3")))
        self.assertIsNone(self.place(("x: [u8; 3]", "x: [u8; 4]")))
        with self.assertRaises(RuntimeError):
            self.place(("fn ", "async fn "))

    def test_each_mutant_has_a_body_of_its_own(self):
        edits = {1: ("one()", "1"), 2: ("two()", "2"), 3: ("two()", "22")}
        text, lines = switched(SOURCE, [(n, [edit], self.place(edit)) for n, edit in edits.items()])
        for n, (old, new) in edits.items():
            first, last = next(at[:2] for at in lines if at[2] == n)
            body = "\n".join(text.split("\n")[first - 1:last])
            self.assertIn(f"__mutant({n}) {{", body)
            self.assertNotIn(old, body.split(f"__mutant({n})")[1].split("} else")[0])
        # Without a mutant, everything is as it was.
        rest = text.replace("if crate::__mutant(1) { 1 } else { one() }", "one()")
        self.assertIn(SOURCE.split("{", 1)[1].split("\nconst")[0].rstrip("}\n"), rest)


if __name__ == "__main__":
    unittest.main()
