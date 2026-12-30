#!/bin/sh
# Run inside `vespa`: gives the bundled package, already deployed there, a second content node on `vespa-1`.
#   $1 copies of each document, $2 how many of them are searchable
set -eu
rm -rf /tmp/app
vespa-deploy fetch /tmp/app
cd /tmp/app
cat > hosts.xml <<'X'
<hosts>
  <host name="vespa"><alias>node1</alias></host>
  <host name="vespa-1"><alias>node2</alias></host>
</hosts>
X
# Vespa asks for this once a cluster has documents, or their copies change.
cat > validation-overrides.xml <<X
<validation-overrides><allow until="$(date -u -d '+7 days' +%F)">redundancy-increase</allow></validation-overrides>
X
sed -i \
  -e 's#<services [^>]*>#&<admin version="2.0"><adminserver hostalias="node1"/></admin>#' \
  -e "s#<redundancy>1</redundancy>#<redundancy>$1</redundancy><engine><proton><searchable-copies>$2</searchable-copies></proton></engine>#" \
  -e 's#<node distribution-key="0" hostalias="node1" */>#&<node distribution-key="1" hostalias="node2"/>#' \
  services.xml
for part in '<admin ' "<redundancy>$1<" 'distribution-key="1"'; do
  grep -q "$part" services.xml || { echo "the bundled services.xml is not shaped as this expects: no $part" >&2; exit 1; }
done
vespa-deploy prepare /tmp/app
vespa-deploy activate
