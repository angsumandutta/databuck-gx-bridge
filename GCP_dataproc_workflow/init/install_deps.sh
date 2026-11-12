#!/bin/bash
# Dataproc cluster initialization action: installs GX + DataBuck SDK on every node.
# Upload this and requirements.txt to gs://YOUR_BUCKET/init/, then in the cluster
# create form: Customize cluster > Initialization actions > gs://YOUR_BUCKET/init/install_deps.sh
# Nodes need internet (or a PyPI mirror) for pip; for a private SDK wheel,
# put the wheel in GCS and reference it in requirements.txt via a local path after gsutil cp.
set -euxo pipefail

BUCKET="YOUR_BUCKET"   # <-- edit

gsutil cp "gs://${BUCKET}/init/requirements.txt" /tmp/requirements.txt
/opt/conda/default/bin/pip install --no-cache-dir -r /tmp/requirements.txt
