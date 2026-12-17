# LDEV-7161: removes optional dependencies from the POMs bundled in the extension.
# Optional dependencies are not needed at runtime, and some of them use POM properties in the
# artifactId (netty-handler: the tcnative artifact). Lucee 8.0 fails to load the extension because of
# that ("No version defined for dependency [io.netty:netty-tcnative]").
import glob
import re
import sys

pattern = re.compile(r"\s*<dependency>(?:(?!</dependency>).)*?<optional>true</optional>(?:(?!</dependency>).)*?</dependency>", re.S)
for f in glob.glob(sys.argv[1] + "/**/*.pom", recursive=True):
    with open(f) as fh:
        s = fh.read()
    n = pattern.sub("", s)
    if n != s:
        with open(f, "w") as fh:
            fh.write(n)
