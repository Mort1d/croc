"""Put the resize test on top of the previous version of the change."""
import re, subprocess
git = lambda *a: subprocess.check_output(["git", *a], text=True)
new = git("show", "HEAD:src/croc/overwrite_test.go")
git("rm", "-rq", "src")
git("checkout", "FETCH_HEAD", "--", "src", "go.mod", "go.sum")
test = re.search(r"func TestReconnectPreservesImmediateResize.*?\n}\n", new, re.S).group(0)
open("src/croc/overwrite_test.go", "a").write("\n" + test)
