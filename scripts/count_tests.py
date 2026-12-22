import pathlib, re
root = pathlib.Path(__file__).resolve().parent.parent
count = 0
for f in sorted((root / "tests").glob("test_*.py")):
    count += len(re.findall(r"^def test_", f.read_text(), flags=re.M))
print(f"{count} tests")
