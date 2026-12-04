# Releasing Qpid Broker-J

This document describes how to prepare, validate, vote on, and publish a Qpid Broker-J release.
Run the shell examples in Bash. Commands that commit, push, promote, or send announcements are publication steps;
complete the preceding verification before executing them.

<!-- toc -->

- [Pre-Requirements](#pre-requirements)
  * [PGP](#pgp)
  * [Maven](#maven)
  * [Java](#java)
  * [Git and Subversion](#git-and-subversion)
  * [Other tools](#other-tools)
  * [Containers](#containers)
  * [WSL](#wsl)
- [Release variables](#release-variables)
- [Release Steps](#release-steps)
- [Email templates](#email-templates)
  * [Vote](#vote)
  * [Vote result](#vote-result)
  * [Announcement](#announcement)

<!-- tocstop -->

## Pre-Requirements

Follow the [Apache Release Policy](https://www.apache.org/legal/release-policy.html),
[Release Signing](https://infra.apache.org/release-signing.html),
[Release Distribution Policy](https://infra.apache.org/release-distribution.html), and
[Publishing of Maven Artifacts](https://www.apache.org/dev/publishing-maven-artifacts.html#dev-env).

### PGP

Install [GNU Privacy Guard](https://www.gnupg.org) and ensure the release signing key is available, valid, and usable
from the release shell. Check the secret key and test signing a temporary file before starting the release.
Configure the signing key and GPG agent as described in the [Maven settings example](examples/maven-settings.md).

Publish the public key following the ASF signing instructions, register its fingerprint at
<https://id.apache.org>, and add it to <https://dist.apache.org/repos/dist/release/qpid/KEYS> before the vote.
Verify that reviewers can retrieve the key and validate signatures using that published key.

### Maven

Install a current Maven 3.x release and configure the Apache credentials and signing settings in `~/.m2/settings.xml`.
The release repository server ID must match the effective POM; the Apache release configuration uses
`apache.releases.https`. Confirm access to the [Apache Nexus UI](https://repository.apache.org/#stagingRepositories).

Check `mvn --version` in the shell that will execute the release. The forked Maven builds must use the intended
JDK, settings, credentials, and signing key as well.

### Java

Use the latest supported JDK 25 update for the release build. The `apache-release` profile requires JDK 25 or later;
the Java 17 compilation baseline does not mean that JDK 17 can build release artifacts.
Check the requirements in the release branch's POM when releasing an older branch.

### Git and Subversion

Install both Git and Subversion. Sources and release tags are stored in Git; release bundles are staged and
published through the `dist.apache.org` Subversion repository. A local file copy is not an SVN publication.

Configure the Git author identity and confirm that the release manager can push to the ASF source repository and
commit to the Qpid distribution repository. Check the Git remote and the POM's SCM URL, especially when working
with a fork. The tag used for `release:perform` must be available from the configured SCM repository.

Start with a clean checkout. Use LF line endings for shell scripts. Any `.gitattributes` rules needed by the release
must be committed: a local file excluded through `.git/info/exclude` is absent from the fresh release checkout.

### Other tools

Install `curl`, GNU `sha512sum`, `tar`, `unzip`, and ImageMagick (`identify`). Website generation also requires the
tools listed in the [qpid-site README](https://github.com/apache/qpid-site/blob/asf-site/README.md).
Keep bundle downloads and distribution working copies outside the source checkout so they cannot enter the source
archive or interfere with RAT and Git checks.

### Containers

The container examples below use Podman, including its `docker://` registry transport syntax. They were exercised
with rootless Podman 4.9.3. Use the same user for building, testing, assembling manifests, and publishing; running
Podman with `sudo` selects different image storage.

Building and testing `linux/arm64` on an x64 host requires an installed and registered QEMU/binfmt handler, or a
native ARM64 builder. Confirm that foreign-architecture containers can execute before building the release images.
The Docker Hub account used for publication must have push access to `apache/qpid-broker-j`.

### WSL

WSL2 is suitable when the Linux JDK, Maven, GPG agent, Git, SVN, and container runtime work from the same shell.
Use a checkout in the Linux filesystem, for example under `~/releases`, and check executable permissions and line
endings. Do not mix Windows and Linux Maven or Git installations during the release. Check available disk space
for Maven builds, downloaded bundles, and container layers.

## Release variables

After checking out the release branch in step 1, set the following values in the same Bash shell used for the
remaining examples. Replace the version placeholders and select the intended next development version.
Stop and investigate any failed command before proceeding.

```bash
set -euo pipefail
version=x.y.z
next_version=x.y.next-SNAPSHOT
rc=1
tag="$version"
candidate="${version}-rc${rc}"
release_source=$(pwd)
release_work=$(mktemp -d "${TMPDIR:-/tmp}/qpid-broker-j-${candidate}.XXXXXX")
dev_dist=https://dist.apache.org/repos/dist/dev/qpid/broker-j
release_dist=https://dist.apache.org/repos/dist/release/qpid/broker-j
```

The Git tag and Maven version are `x.y.z`; the candidate directory is `x.y.z-rc1`, and the final distribution
directory is `x.y.z`. Increment the RC number for another candidate. Preserve the release working directory and
verification logs until publication is complete.

## Release Steps

1.  Check out the sources from the ASF repository. For a major or minor release, use `main`:

    ```bash
    git clone https://gitbox.apache.org/repos/asf/qpid-broker-j.git qpid-broker-j
    cd qpid-broker-j
    ```

    For a bugfix release, check out the appropriate support branch if `main` contains changes that must not be
    included, for example with `git clone --branch 10.1.x ...`. Set the release variables above, inspect
    `git status --short`, and confirm that the checkout contains the intended changes.

2.  Run RAT to verify source license headers:

    ```bash
    mvn apache-rat:check
    ```

3.  Add missing license headers and correct RAT exclusions where necessary. Commit the changes before preparing
    the release.

4.  Check that images do not contain a non-free ICC profile:

    ```bash
    find . -regextype posix-extended -iregex '.*\.(jpg|png|ico|tif)' \
      -exec sh -c 'identify -verbose "$0" | grep -i copyright && echo "$0"' {} \;
    ```

5.  Validate the release build with tests enabled:

    ```bash
    mvn clean install -Papache-release,java-mms.1-0
    ```

    Run the other applicable protocol and message-store test profiles described in the
    [build instructions](build-instructions.md). Retain the results and record the JDKs used. A successful build
    with `-DskipTests` does not replace release validation. If GPG prompts for every artifact, check its agent and
    the [signing settings](examples/maven-settings.md) before proceeding.

6.  Verify third-party licenses and dependency changes:

    ```bash
    mvn -Pdependency-check prepare-package -DskipTests
    ```

    Resolve failures and update LICENSE, NOTICE, and dependency reference files as required. The standard
    distribution must pass this check without enabling optional integrations that change its dependencies.

7.  Review unresolved JIRAs assigned to the release. Resolve them or move them to the appropriate version, and
    confirm the release notes. Coordinate security fixes and their disclosure with the project's security process.

8.  Build and stage the release candidate.

    * For a new attempt after a rejected candidate, first drop its Maven staging repository and identify the
      failed Git tag and preparation commits. Follow the Maven release rollback instructions or restore the
      intended development state before preparing again. Only remove a tag belonging to an abandoned candidate;
      never replace a tag for a published release. Keep the failed candidate's identity in the vote history.

    * Handle the inactive Graylog module before tagging. Its POM is included in the source archive, but the
      `graylog` profile is inactive in the standard release reactor, so `autoVersionSubmodules` does not update it.
      Change the parent version in `broker-plugins/graylog-logging-logback/pom.xml` to `$version`, then commit it:

      ```bash
      git add broker-plugins/graylog-logging-logback/pom.xml
      git commit -m "Set Graylog module parent to release version $version"
      ```

      Do not enable `-Pgraylog` or `-Dgraylog` for the standard release. This also adds the integration to the
      broker dependencies; the integration and its externally supplied library are excluded from the standard
      distribution. Check other inactive modules for the same parent-version issue.

    * Prepare the release from a clean working tree:

      ```bash
      mvn release:clean
      mvn release:prepare -Papache-release,java-mms.1-0 \
        -DautoVersionSubmodules=true \
        -DreleaseVersion="$version" -DdevelopmentVersion="$next_version" -Dtag="$tag" \
        -DpreparationGoals="clean verify"
      ```

      `release:prepare` validates the release POMs, commits and tags the release, then commits the next development
      version. It pushes Git changes by default. To review those changes before pushing, explicitly use
      `-DpushChanges=false`; then push the branch and tag before `release:perform`.

      If the tests have already passed on the candidate's source and repeating them is unnecessary, add
      `-Darguments="-DskipTests"` to the prepare command. This passes the option to its forked Maven build.
      Keep `clean verify` so compilation, packaging, and other verification still run. `-DskipTests` skips test
      execution while retaining test compilation; use it only after recording the relevant test results.

    * After preparation, change the Graylog POM's parent version on the development branch to `$next_version`
      and commit that change. Review and push the branch if needed:

      ```bash
      git add broker-plugins/graylog-logging-logback/pom.xml
      git commit -m "Set Graylog module parent to development version $next_version"
      git push origin HEAD
      ```

      This development commit does not change the release tag. Verify the Graylog parent and root version in the
      tag, the release plugin's `scm.tag` and SCM URL in `release.properties`, and the remote tag:

      ```bash
      git show "$tag:pom.xml"
      git show "$tag:broker-plugins/graylog-logging-logback/pom.xml"
      git rev-parse "$tag^{commit}"
      git ls-remote origin "refs/tags/$tag" "refs/tags/$tag^{}"
      ```

      If preparation used `pushChanges=false`, also push the tag with `git push origin "refs/tags/$tag"`.
      A change committed only on the development branch cannot fix an incorrect tagged POM. Correct the candidate
      and prepare it again if the tag is wrong. Preserve `release.properties`; do not run `release:clean` between
      successful preparation and performance.

    * Build the tagged candidate and deploy its Maven artifacts to staging:

      ```bash
      mvn release:perform -Papache-release,java-mms.1-0 -Darguments="-DskipTests"
      ```

      `release:perform` checks out the SCM tag, normally into `target/checkout`, and builds that checkout.
      Uncommitted files and later development commits are not its source. The example skips repeating the tests
      validated above; omit `-Darguments="-DskipTests"` to run them again.

    * Close the staging repository in the [Apache Nexus UI](https://repository.apache.org/#stagingRepositories).
      Check that closing succeeds, inspect its contents, and record its actual URL:

      ```bash
      staging_repo=https://repository.apache.org/content/repositories/orgapacheqpid-####
      ```

    * Download and verify the source and binary bundles into a fresh SVN working copy. There must be three
      archives, each with a detached signature and a SHA-512 checksum: nine files in total. Keep the source archive
      at the candidate root and the binary archives under `binaries/`; the website relies on this layout.

      ```bash
      svn checkout --depth empty "$dev_dist" "$release_work/dist-dev"
      mkdir -p "$release_work/dist-dev/$candidate/binaries"
      (
        cd "$release_work/dist-dev/$candidate"
        for bundle in "apache-qpid-broker-j-$version-src.tar.gz" \
                      "binaries/apache-qpid-broker-j-$version-bin.tar.gz" \
                      "binaries/apache-qpid-broker-j-$version-bin.zip"; do
          name=${bundle##*/}
          artifact_url="$staging_repo/org/apache/qpid/apache-qpid-broker-j/$version/$name"
          curl --fail --location --output "$bundle" "$artifact_url"
          curl --fail --location --output "$bundle.asc" "$artifact_url.asc"
          gpg --verify "$bundle.asc" "$bundle"
          (
            cd "$(dirname "$bundle")"
            sha512sum "$name" > "$name.sha512"
            sha512sum --check "$name.sha512"
          )
        done
      )
      svn add "$release_work/dist-dev/$candidate"
      svn status "$release_work/dist-dev"
      svn diff --summarize "$release_work/dist-dev"
      ```

      Check the signing fingerprint against the published Qpid KEYS file. Generating a checksum verifies no
      provenance on its own; verify the archive's signature before generating the distribution checksum.
      Inspect the source archive and build/test the extracted source. Smoke-test the extracted binary bundles
      and confirm that no SNAPSHOT project artifacts or unintended optional libraries are included.

    * Commit the candidate to make it visible on `dist.apache.org`:

      ```bash
      svn commit "$release_work/dist-dev/$candidate" \
        -m "Stage Apache Qpid Broker-J $version RC$rc"
      svn ls --recursive "$dev_dist/$candidate/"
      curl --fail --location --head "$dev_dist/$candidate/apache-qpid-broker-j-$version-src.tar.gz"
      ```

      Verify the public candidate URL and all nine files before sending the vote. Downloading bundles locally,
      or running `svn add` without `svn commit`, does not publish them.

    * Send a `[VOTE]` email to **users@qpid.apache.org** using the template below. Include the candidate URL,
      Maven staging URL, Git tag/commit, release notes, signing fingerprint, and testing information. Check that
      the optional Maven repository XML uses the same staging URL as the message body.

9.  Allow the vote to run for at least 72 hours normally. Under ASF release policy, a passing vote requires at least
    three binding +1 votes and more positive binding votes than negative binding votes. PMC votes are binding;
    report non-binding votes separately. Follow the project's release-voting rules and the ASF policy for any
    expedited vote.

    * Send a `[RESULT][VOTE]` reply on the vote thread, with the binding and non-binding totals and a link to the vote.
    * Release the approved Maven staging repository using the Nexus `Release` action.
    * Copy the approved candidate to the final distribution location. This URL-to-URL SVN copy commits immediately:

      ```bash
      svn copy "$dev_dist/$candidate" "$release_dist/$version" \
        -m "Publish Apache Qpid Broker-J $version release artifacts"
      svn ls --recursive "$release_dist/$version/"
      ```

    Promote the voted artifacts without rebuilding or modifying them. If the vote fails, report the result, drop
    that staging repository, resolve the issues, increment the RC number, and prepare a new candidate at step 8.

10. Wait for publication to reach the CDN and Maven Central. Check actual files, not just directory listings or
    Maven search results. The following verifies the three archives and their signatures/checksums on the CDN,
    plus representative Maven artifacts:

    ```bash
    for bundle in "apache-qpid-broker-j-$version-src.tar.gz" \
                  "binaries/apache-qpid-broker-j-$version-bin.tar.gz" \
                  "binaries/apache-qpid-broker-j-$version-bin.zip"; do
      for suffix in "" .asc .sha512; do
        curl --fail --location --head "https://dlcdn.apache.org/qpid/broker-j/$version/$bundle$suffix"
      done
    done
    maven_base=https://repo.maven.apache.org/maven2/org/apache/qpid
    for artifact in "qpid-broker-parent/$version/qpid-broker-parent-$version.pom" \
                    "qpid-broker/$version/qpid-broker-$version.pom" \
                    "qpid-broker-core/$version/qpid-broker-core-$version.jar"; do
      curl --fail --location --head "$maven_base/$artifact"
      curl --fail --location --head "$maven_base/$artifact.asc"
    done
    ```

    Investigate failures and allow synchronization to finish before advertising the release. Preserve the checksums
    so a downloaded public archive can be compared with the approved candidate.

11. Generate and review website changes on the `asf-site` branch of `qpid-site`, following its
    [README](https://github.com/apache/qpid-site/blob/asf-site/README.md):

    ```bash
    git clone --branch asf-site https://gitbox.apache.org/repos/asf/qpid-site.git "$release_work/qpid-site"
    cd "$release_work/qpid-site"
    make gen-broker-j-release RELEASE="$version" SOURCE_RELEASE="$tag"
    ```

    Update `input/_transom_config.py`, `input/releases/index.md`, and the generated release notes under
    `input/releases/qpid-broker-j-$version/`. Confirm that the download and component pages resolve to the new
    release. For security fixes, prepare `input/cves/` advisories and their security index entries, checking CVE IDs,
    affected/fixed versions, severity, descriptions, credits, and references against the approved CVE records.
    Coordinate their publication with the agreed disclosure timing.

    ```bash
    make render
    make check-links
    make publish
    git diff --check
    git status --short
    ```

    Inspect the rendered pages. Resolve missing documentation properties, such as an unexpanded
    `${oracleBdbProductOverviewUrl}`, and verify relative JMS documentation links from the generated release pages.
    `make render` writes the local preview under `output/`; `make publish` renders local files under `content/`.
    The live website changes when the corresponding commit is pushed to `asf-site`.

    Stage matching source and generated files together and review the staged diff. Use separate commits for the
    release pages and CVE advisories, including their corresponding rendered files in each commit. Suggested messages
    are `Update site for Qpid Broker-J release x.y.z` and `Add Qpid Broker-J YYYY CVE advisories`.
    After review and at the agreed publication time, push those commits and verify the live pages and download links.

12. Mark the version as released in JIRA and close the completed issues assigned to it.

13. Send the announcement to **users@qpid.apache.org**, **dev@qpid.apache.org**, and **announce@apache.org**, using
    the template below. Check every linked page on the live site first. Mention security fixes when applicable.
    Use the release manager's `apache.org` From address for `announce@apache.org`; see the
    [ASF email instructions](https://infra.apache.org/committer-email.html).

14. After the new release is announced, verify that all files of a superseded release exist under
    `https://archive.apache.org/dist/qpid/broker-j/OLD_VERSION/`, including signatures and checksums, before removing
    its directory from the current distribution area. Retain versions that are still maintained on other release
    lines. For a release that is ready to be removed, verify each expected file over HTTP:

    ```bash
    previous_version=OLD_VERSION
    for bundle in "apache-qpid-broker-j-$previous_version-src.tar.gz" \
                  "binaries/apache-qpid-broker-j-$previous_version-bin.tar.gz" \
                  "binaries/apache-qpid-broker-j-$previous_version-bin.zip"; do
      for suffix in "" .asc .sha512; do
        curl --fail --location --head \
          "https://archive.apache.org/dist/qpid/broker-j/$previous_version/$bundle$suffix"
      done
    done
    ```

    Once the archived files are confirmed, remove the superseded distribution directory with an SVN commit:

    ```bash
    svn delete "$release_dist/$previous_version" \
      -m "Remove superseded Qpid Broker-J $previous_version release from current distribution"
    ```

    This removes the source and binary bundles together with their sidecars from current distribution; the archived
    release, Git tag, and Maven Central artifacts remain available.

15. Update Jenkins jobs and other release/version references where required.

16. Build, test, and publish container images for the approved release.

    * Prepare an isolated container context from the release tag and the already verified binary archive:

      ```bash
      container_work="$release_work/container"
      mkdir "$container_work"
      git -C "$release_source" archive "$tag" qpid-docker | tar -x -C "$container_work"
      cd "$container_work/qpid-docker"
      binary_archive="$release_work/dist-dev/$candidate/binaries/apache-qpid-broker-j-$version-bin.tar.gz"
      ./docker-build.sh --local-dist-path "$binary_archive"
      container_context="$container_work/qpid-docker/qpid-broker-j/$version/docker"
      container_tag="${version}-java25"
      ```

      `docker-build.sh` prepares files; it does not build or push an image. If working on a different machine,
      download the published release binary and verify its signature and checksum before using `--local-dist-path`.
      The `--release "$version"` option downloads and extracts a release, then removes the downloaded archive.
      For release work, retain and verify an archive separately and supply it with `--local-dist-path`.

      Use the Temurin `25-jre` Ubuntu and `25-jre-alpine` bases. Inspect both upstream manifests to confirm that
      they provide `linux/amd64` and `linux/arm64`. For older tags whose Containerfile still uses Java 17, review and
      record the two base-image changes in the isolated context. Record the resolved base digests and Java update
      version: floating base tags may change the result of a later rebuild.

      ```bash
      podman manifest inspect docker://docker.io/library/eclipse-temurin:25-jre
      podman manifest inspect docker://docker.io/library/eclipse-temurin:25-jre-alpine
      ```

    * Build all four images, passing the Broker-J version explicitly so image labels are not `unknown`:

      ```bash
      for qpid_os in ubuntu alpine; do
        qpid_suffix=
        if [ "$qpid_os" = alpine ]; then
          qpid_suffix=-alpine
        fi
        for qpid_arch in amd64 arm64; do
          podman build --platform "linux/$qpid_arch" \
            --pull=always --skip-unused-stages --format docker \
            --build-arg "OS_NAME=$qpid_os" --build-arg "BROKER_VERSION=$version" \
            --tag "localhost/qpid-broker-j:${container_tag}${qpid_suffix}-$qpid_arch" \
            --iidfile "$container_work/$qpid_os-$qpid_arch.iid" \
            --logfile "$container_work/build-$qpid_os-$qpid_arch.log" \
            --file "$container_context/Containerfile" "$container_context"
        done
      done
      ```

    * Smoke-test each of the four platform images before publishing. Use a fresh named volume, temporary
      credentials, and localhost-only ports for each run. For example, start one image with:

      ```bash
      podman volume create qpid-release-smoke-data
      podman run --detach --name qpid-release-smoke --pull=never --platform linux/amd64 \
        --publish 127.0.0.1::8080 --publish 127.0.0.1::5672 \
        --volume qpid-release-smoke-data:/qpid-broker-j/work \
        --env QPID_ADMIN_USER=release-smoke --env QPID_ADMIN_PASSWORD=temporary-test-password \
        "localhost/qpid-broker-j:$container_tag-amd64"
      podman port qpid-release-smoke
      podman exec qpid-release-smoke java -version
      podman exec qpid-release-smoke id -u
      podman exec qpid-release-smoke uname -m
      ```

      Wait for readiness and verify the image architecture, UID 1001, Java 25, and the Broker-J version label.
      Check that authenticated HTTP management reports `$version`, the web UI loads, unauthenticated management
      API access returns HTTP 401, and the default BDB virtual host is active. Use an AMQP 1.0 client to send and
      receive a persistent message on a durable queue, checking the payload. Send another persistent message,
      stop and restart the same container with its volume, and verify that the message can still be received.

      Stop with `podman stop --time 30 qpid-release-smoke` and restart with `podman start qpid-release-smoke`
      for the persistence check. After testing, stop the broker again, confirm `BRK-1005 : Stopped`, and check for
      an OOM kill. Exit status 143 is normal for Java after SIGTERM; investigate errors and shutdown warnings rather
      than judging shutdown solely by the exit status. Save the tested image IDs, logs, and outcomes. State whether
      ARM64 was tested under QEMU or on native hardware. Remove the test container and volume after completing
      the checks, then repeat for each other OS/platform combination:

      ```bash
      podman stop --time 30 qpid-release-smoke
      podman logs qpid-release-smoke
      podman inspect --format '{{json .State}}' qpid-release-smoke
      podman rm qpid-release-smoke
      podman volume rm qpid-release-smoke-data
      ```

      Record `podman image inspect --format '{{.Size}}' IMAGE` if comparing local image sizes. Compressed registry
      layer sizes measure download size instead; compare the same architecture and do not sum both platforms as
      though a user downloads both. Shared layers reduce additional storage and transfer costs.

    * Create one manifest list per OS variant and verify that each references exactly the tested amd64 and arm64
      images. If repeating a build, use fresh local names or inspect and remove the previous local manifest list
      before recreating it; appending can retain images from an earlier build.

      ```bash
      podman manifest create "localhost/qpid-broker-j:$container_tag" \
        "containers-storage:localhost/qpid-broker-j:$container_tag-amd64" \
        "containers-storage:localhost/qpid-broker-j:$container_tag-arm64"
      podman manifest create "localhost/qpid-broker-j:$container_tag-alpine" \
        "containers-storage:localhost/qpid-broker-j:$container_tag-alpine-amd64" \
        "containers-storage:localhost/qpid-broker-j:$container_tag-alpine-arm64"
      podman manifest inspect "localhost/qpid-broker-j:$container_tag"
      podman manifest inspect "localhost/qpid-broker-j:$container_tag-alpine"
      ```

    * Publish the versioned tags using the account with Docker Hub push permission. Supply an access token at
      the login password prompt. These commands upload the manifest lists and both platform images:

      ```bash
      podman login --username YOUR_DOCKERHUB_USERNAME docker.io
      podman manifest push --all "localhost/qpid-broker-j:$container_tag" \
        "docker://docker.io/apache/qpid-broker-j:$version"
      podman manifest push --all "localhost/qpid-broker-j:$container_tag-alpine" \
        "docker://docker.io/apache/qpid-broker-j:$version-alpine"
      ```

      Verify both versioned tags before updating the moving aliases for the current recommended release:

      ```bash
      podman manifest inspect "docker://docker.io/apache/qpid-broker-j:$version"
      podman manifest inspect "docker://docker.io/apache/qpid-broker-j:$version-alpine"
      podman manifest push --all "localhost/qpid-broker-j:$container_tag" \
        docker://docker.io/apache/qpid-broker-j:latest
      podman manifest push --all "localhost/qpid-broker-j:$container_tag-alpine" \
        docker://docker.io/apache/qpid-broker-j:latest-alpine
      ```

      Do not move `latest` to an older maintenance release. Verify public access without account credentials,
      both platforms under all published tags, downloadable platform manifests/configurations/layers, and matching
      image configuration digests against the tested image IDs. Check that each `latest` alias matches its versioned
      tag. Publication can recompress layers, so a registry manifest digest may differ from its local-storage manifest;
      compare image configuration digests and uncompressed layer identities as well. See the
      [Podman manifest push documentation](https://docs.podman.io/en/latest/markdown/podman-manifest-push.1.html).

## Email templates

Replace every placeholder and verify the URLs before sending. The templates below are plain text; shell variables
are not expanded automatically by a mail client.

### Vote

```text
Subject: [VOTE] Release Apache Qpid Broker-J x.y.z RC1

Hi all,

I have built a release candidate for Apache Qpid Broker-J x.y.z.
Please test the candidate and vote on its release.

Source and binary archives, signatures, and SHA-512 checksums:
https://dist.apache.org/repos/dist/dev/qpid/broker-j/x.y.z-rc1/

Maven staging repository:
https://repository.apache.org/content/repositories/orgapacheqpid-####/

Git tag: x.y.z
Commit: FULL_COMMIT_ID
Signing key fingerprint: FULL_FINGERPRINT
Release notes: JIRA_RELEASE_NOTES_URL
Validation performed: JDKS_PLATFORMS_AND_TEST_RESULTS

The vote will remain open for at least 72 hours.

To test Maven artifacts, add the following temporary repository to your POM:

<repositories>
  <repository>
    <id>qpid-release-candidate</id>
    <url>https://repository.apache.org/content/repositories/orgapacheqpid-####/</url>
  </repository>
</repositories>

Regards,
RELEASE_MANAGER
```

### Vote result

```text
Subject: [RESULT][VOTE] Release Apache Qpid Broker-J x.y.z RC1

Hi all,

The vote has passed with the following results:
Binding: BINDING_PLUS_ONE +1, BINDING_ZERO 0, BINDING_MINUS_ONE -1
Non-binding: NON_BINDING_PLUS_ONE +1, NON_BINDING_ZERO 0, NON_BINDING_MINUS_ONE -1

Vote thread: VOTE_ARCHIVE_URL

I will publish the approved artifacts and update the website. The release
announcement will follow once the artifacts and pages are publicly available.

Thanks to everyone who tested and voted.

Regards,
RELEASE_MANAGER
```

### Announcement

```text
Subject: [ANNOUNCE] Apache Qpid Broker-J x.y.z released

The Apache Qpid community is pleased to announce Apache Qpid Broker-J x.y.z.

Apache Qpid Broker-J is a Java messaging broker supporting AMQP 1.0
(ISO/IEC 19464) and the legacy AMQP protocols 0-10, 0-9-1, 0-9, and 0-8.

This release contains bug fixes and improvements.
ADD A SECURITY-FIX SUMMARY AND ADVISORY LINKS IF APPLICABLE.

Downloads:
https://qpid.apache.org/download.html

Release notes:
https://qpid.apache.org/releases/qpid-broker-j-x.y.z/release-notes.html

Project information:
https://qpid.apache.org/components/broker-j/index.html

Thanks to everyone involved,
The Apache Qpid team
```
