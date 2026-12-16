#!/bin/sh
set -eu
cd "$(dirname "$0")"
mkdir -p jars
fetch() {
    artifact=$1/$2/$3/$2-$3.jar
    file=jars/$2-$3.jar
    url=https://repo.maven.apache.org/maven2/$artifact
    sha=$(curl -fsSL "$url.sha1")
    if ! echo "$sha  $file" | sha1sum -c --status; then
        curl --retry 3 -fLsS "$url" -o "$file.part"
        echo "$sha  $file.part" | sha1sum -c -
        mv "$file.part" "$file"
    fi
}
fetch org/apache/hadoop hadoop-aws 3.5.0
fetch software/amazon/awssdk bundle 2.35.4
fetch software/amazon/s3/analyticsaccelerator analyticsaccelerator-s3 1.3.1
fetch org/wildfly/openssl wildfly-openssl 2.2.5.Final
