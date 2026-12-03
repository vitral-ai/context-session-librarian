#!/usr/bin/env bash
# Run from the repository root. The reviewed tree must equal the protected merge.
set -euo pipefail

if [[ $# != 7 ]]; then
  echo 'usage: publish_release.sh TAG REVIEWED_SHA MERGED_SHA NOTES TEST_RUN IMAGE_RUN NATIVE_RUN' >&2
  exit 2
fi
tag=$1
reviewed=$2
merged=$3
notes=$4
repo=vitral-ai/context-session-librarian
url=https://github.com/$repo.git
[[ $tag =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]]
[[ $reviewed =~ ^[0-9a-f]{40}$ && $merged =~ ^[0-9a-f]{40}$ ]]
[[ -s $notes ]]
git fetch "$url" refs/heads/main
git cat-file -e "$reviewed^{commit}"
git cat-file -e "$merged^{commit}"
git merge-base --is-ancestor "$merged" FETCH_HEAD
git merge-base --is-ancestor "$reviewed" "$merged"
if ! git diff --quiet "$reviewed^{tree}" "$merged^{tree}"; then
  echo 'refusing publication: protected merge tree differs from reviewed tree' >&2
  exit 1
fi
[[ $(git show "$merged:VERSION" | tr -d '\r\n') == "${tag#v}" ]]

# Runs may validate the reviewed head or its identical protected merge, never a
# different commit. These three workflow identities are fixed, not caller input.
for spec in "$5:Tests" "$6:Workload image source" "$7:Isolated native validation"; do
  run_id=${spec%%:*}
  workflow_name=${spec#*:}
  [[ $run_id =~ ^[0-9]+$ ]]
  result=$(gh run view "$run_id" --repo "$repo" --json headSha,name,status,conclusion)
  python3 -c 'import json,sys
r=json.loads(sys.argv[1])
if not (r["headSha"] in sys.argv[3:5] and r["name"] == sys.argv[2]
        and r["status"] == "completed" and r["conclusion"] == "success"):
    sys.exit("refusing publication: workflow identity, SHA or success mismatch")
' "$result" "$workflow_name" "$reviewed" "$merged"
done

# All read-only gates precede both tag and release creation. No existing tag is
# moved, deleted or reused by this command.
if git ls-remote --exit-code --tags "$url" "refs/tags/$tag" >/dev/null; then
  echo 'refusing publication: remote tag already exists' >&2
  exit 1
else
  code=$?
  [[ $code == 2 ]] # An absent ref, not a transport/authentication failure.
fi
git tag -a "$tag" "$merged" -m "CSL $tag"
git push "$url" "refs/tags/$tag"
tag_object=$(git rev-parse "refs/tags/$tag")
remote_object=$(gh api "repos/$repo/git/ref/tags/$tag")
remote_target=$(gh api "repos/$repo/git/tags/$tag_object")
python3 -c 'import json,sys
ref,tag=map(json.loads,sys.argv[1:3])
if not (ref["object"]["type"] == "tag" and ref["object"]["sha"] == sys.argv[3]
        and tag["object"]["type"] == "commit" and tag["object"]["sha"] == sys.argv[4]):
    sys.exit("refusing publication: canonical annotated tag target mismatch")
' "$remote_object" "$remote_target" "$tag_object" "$merged"
gh release create "$tag" --repo "$repo" --verify-tag --title "CSL $tag" --notes-file "$notes"
