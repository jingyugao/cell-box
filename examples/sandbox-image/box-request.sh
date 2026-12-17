#!/bin/sh
# Render POST /v1/boxes. Volume IDs must belong to the same owner/profile.
set -eu
: "${PROJECT_ID:?}" "${REVISION_ID:?}" "${HOME_VOLUME_ID:?}" "${WORKSPACE_VOLUME_ID:?}"
jq -n --arg owner "$PROJECT_ID" --arg revision "$REVISION_ID" \
    --arg home "$HOME_VOLUME_ID" --arg workspace "$WORKSPACE_VOLUME_ID" '
    if ([$home,$workspace]|unique|length) != 2 then error("Expected two distinct volumes") else
    {ownerKey: $owner, revisionId: $revision,
     mounts: [
        {volumeId: $home, mountPath: "/home/agent"},
        {volumeId: $workspace, mountPath: "/home/agent/workspace"}
     ]} end'
