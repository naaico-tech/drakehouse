{{- define "limnos.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{/* Selector labels; call with (list $ "component"). */}}
{{- define "limnos.selectorLabels" -}}
app.kubernetes.io/name: {{ (index . 0).Chart.Name }}
app.kubernetes.io/instance: {{ (index . 0).Release.Name }}
app.kubernetes.io/component: {{ index . 1 }}
{{- end -}}

{{- define "limnos.labels" -}}
{{ include "limnos.selectorLabels" . }}
app.kubernetes.io/managed-by: {{ (index . 0).Release.Service }}
helm.sh/chart: {{ printf "%s-%s" (index . 0).Chart.Name (index . 0).Chart.Version }}
{{- end -}}

{{/* The PostgreSQL server itself: backups, restores and PgBouncer connect here. */}}
{{- define "limnos.pgServerHost" -}}
{{- if .Values.postgresql.enabled -}}
{{ include "limnos.fullname" . }}-postgresql
{{- else -}}
{{ required "postgresql.host is required: point the chart at your PostgreSQL, or install with -f values-trial.yaml for a bundled one" .Values.postgresql.host }}
{{- end -}}
{{- end -}}

{{/* Where the catalog's users connect: PgBouncer when it is on, else the server. */}}
{{- define "limnos.pgHost" -}}
{{- if .Values.pgbouncer.enabled -}}
{{ include "limnos.fullname" . }}-pgbouncer
{{- else -}}
{{ include "limnos.pgServerHost" . }}
{{- end -}}
{{- end -}}

{{- define "limnos.pgPort" -}}
{{ ternary 6432 .Values.postgresql.port .Values.pgbouncer.enabled }}
{{- end -}}

{{- define "limnos.s3Endpoint" -}}
{{- if .Values.s3.enabled -}}
{{ include "limnos.fullname" . }}-s3:9000
{{- else -}}
{{ required "s3.endpoint is required: point the chart at your bucket's endpoint, or install with -f values-trial.yaml for a bundled one" .Values.s3.endpoint }}
{{- end -}}
{{- end -}}

{{/* libpq DSN for the catalog database, through PgBouncer when it is on. */}}
{{- define "limnos.pgDsn" -}}
dbname={{ .Values.postgresql.database }} host={{ include "limnos.pgHost" . }} port={{ include "limnos.pgPort" . }} user={{ .Values.postgresql.user }} password=$(PG_PASSWORD)
{{- end -}}

{{- define "limnos.secretName" -}}
{{ include "limnos.fullname" . }}-secrets
{{- end -}}

{{/* Env var source from the chart Secret; call with (list $ "key"). */}}
{{- define "limnos.secretEnv" -}}
valueFrom:
  secretKeyRef:
    name: {{ include "limnos.secretName" (index . 0) }}
    key: {{ index . 1 }}
{{- end -}}

{{- define "limnos.securityContext" -}}
allowPrivilegeEscalation: false
capabilities:
  drop: [ALL]
{{- end -}}

{{- define "limnos.quackService" -}}
{{ include "limnos.fullname" . }}-quack
{{- end -}}

{{/* DNS domain of the Quack pods. Namespaced, since curl refuses a certificate wildcard with a single dot. */}}
{{- define "limnos.quackDomain" -}}
{{ include "limnos.quackService" . }}.{{ .Release.Namespace }}.svc
{{- end -}}

{{/* The first Quack pod's DNS name, which the gateway attaches to. */}}
{{- define "limnos.quackHost" -}}
{{ include "limnos.quackService" . }}-0.{{ include "limnos.quackDomain" . }}
{{- end -}}

{{- define "limnos.quackTlsSecret" -}}
{{ .Values.quack.tls.existingSecret | default (printf "%s-quack-tls" (include "limnos.fullname" .)) }}
{{- end -}}

{{/* Env vars that attach the lake (catalog in PostgreSQL, data in S3), as Compose sets them. */}}
{{- define "limnos.lakeEnv" -}}
- name: PG_PASSWORD
  {{- include "limnos.secretEnv" (list . "pg-password") | nindent 2 }}
# shortcut: the password is spliced into a libpq DSN, so it must not contain spaces
# or quotes (generated ones never do); quote it in the consumers if external ones need it.
- name: PG_DSN
  value: {{ include "limnos.pgDsn" . | quote }}
- name: S3_ENDPOINT
  value: {{ include "limnos.s3Endpoint" . | quote }}
- name: S3_ACCESS_KEY
  {{- include "limnos.secretEnv" (list . "s3-access-key") | nindent 2 }}
- name: S3_SECRET_KEY
  {{- include "limnos.secretEnv" (list . "s3-secret-key") | nindent 2 }}
- name: LAKE_BUCKET
  value: {{ .Values.s3.bucket | quote }}
{{- end -}}

{{/* Init container that waits for the catalog, so a pod doesn't crash-loop into a long back-off. */}}
{{- define "limnos.waitForPostgresql" -}}
- name: wait-for-postgresql
  image: {{ .Values.postgresql.image }}
  securityContext:
    {{- include "limnos.securityContext" . | nindent 4 }}
  command: [sh, -c, 'until pg_isready -h "{{ include "limnos.pgHost" . }}" -p "{{ include "limnos.pgPort" . }}" -U "{{ .Values.postgresql.user }}"; do sleep 2; done']
  resources:
    requests: {cpu: 10m, memory: 16Mi}
    limits: {memory: 64Mi}
{{- end -}}

{{- define "limnos.podSecurityContext" -}}
runAsNonRoot: true
runAsUser: 10001
runAsGroup: 10001
seccompProfile:
  type: RuntimeDefault
{{- end -}}

{{/* libpq env vars for psql, pg_dump and pg_restore against the catalog database, straight to the
server: pg_dump and pg_restore need a session of their own, which transaction pooling doesn't give. */}}
{{- define "limnos.pgClientEnv" -}}
- name: PGHOST
  value: {{ include "limnos.pgServerHost" . | quote }}
- name: PGPORT
  value: {{ .Values.postgresql.port | quote }}
- name: PGDATABASE
  value: {{ .Values.postgresql.database | quote }}
- name: PGUSER
  value: {{ .Values.postgresql.user | quote }}
- name: PGPASSWORD
  {{- include "limnos.secretEnv" (list . "pg-password") | nindent 2 }}
{{- end -}}

{{- define "limnos.edgeTlsSecret" -}}
{{ .Values.edge.tls.existingSecret | default (printf "%s-edge-tls" (include "limnos.fullname" .)) }}
{{- end -}}

{{/* AWS CLI env vars for the lake bucket. */}}
{{- define "limnos.awsEnv" -}}
- name: AWS_ACCESS_KEY_ID
  {{- include "limnos.secretEnv" (list . "s3-access-key") | nindent 2 }}
- name: AWS_SECRET_ACCESS_KEY
  {{- include "limnos.secretEnv" (list . "s3-secret-key") | nindent 2 }}
- name: AWS_DEFAULT_REGION
  value: us-east-1
- name: AWS_ENDPOINT_URL
  value: http://{{ include "limnos.s3Endpoint" . }}
- name: HOME
  value: /tmp
- name: LAKE_BUCKET
  value: {{ .Values.s3.bucket | quote }}
{{- end -}}

{{/* Labels of one pool's Quack servers or gateways; call with (list $ "component" "pool"). */}}
{{- define "limnos.poolSelectorLabels" -}}
{{ include "limnos.selectorLabels" (list (index . 0) (index . 1)) }}
limnos.io/pool: {{ index . 2 }}
{{- end -}}

{{/* Server pools: the default one from quack.replicas, then quack.pools. Each entry gets
quack/gateway: the names of its StatefulSets. Parse with fromYamlArray. */}}
{{- define "limnos.pools" -}}
{{- $full := include "limnos.fullname" . -}}
{{- $pools := list (dict "name" "default" "replicas" .Values.quack.replicas "quack" (printf "%s-quack" $full) "gateway" (printf "%s-gateway" $full)) -}}
{{- range .Values.quack.pools -}}
{{- if or (not (regexMatch "^[a-z0-9]([-a-z0-9]{0,18}[a-z0-9])?$" (toString .name))) (has .name (list "default" "pods")) -}}
{{- fail (printf "quack.pools: %q is not a pool name: use up to 20 lower-case letters, digits and dashes, not default or pods" (toString .name)) -}}
{{- end -}}
{{- $pools = append $pools (merge (dict "quack" (printf "%s-quack-%s" $full .name) "gateway" (printf "%s-gateway-%s" $full .name)) .) -}}
{{- end -}}
{{- /* max: the most Quack servers a pool runs, and so attaches (see quack-autoscale.yaml) */ -}}
{{- $out := list -}}
{{- range $pools -}}
{{- $max := .replicas -}}
{{- if $.Values.quack.autoscaling.enabled -}}
{{- $max = .maxReplicas | default $.Values.quack.autoscaling.maxReplicas -}}
{{- if lt (int $max) (int .replicas) -}}
{{- fail (printf "quack: pool %s has maxReplicas %v under its replicas %v" .name $max .replicas) -}}
{{- end -}}
{{- end -}}
{{- $out = append $out (merge (dict "max" $max) .) -}}
{{- end -}}
{{- toYaml $out -}}
{{- end -}}

{{/* A NetworkPolicy peer: the release's pods of one component; call with (list $ "component"). */}}
{{- define "limnos.peer" -}}
- podSelector:
    matchLabels:
      {{- include "limnos.selectorLabels" . | nindent 6 }}
{{- end -}}

{{/* Egress rules (list items) for DNS, the catalog and the bucket. */}}
{{- define "limnos.egressDns" -}}
- ports:
    - {port: 53, protocol: UDP}
    - {port: 53, protocol: TCP}
{{- end -}}

{{/* The PostgreSQL server itself, bundled or external. */}}
{{- define "limnos.egressPgServer" -}}
{{- if .Values.postgresql.enabled }}
- to:
    {{- include "limnos.peer" (list . "postgresql") | nindent 4 }}
  ports: [{port: {{ .Values.postgresql.port }}}]
{{- else }}
- ports: [{port: {{ .Values.postgresql.port }}}]
  {{- with .Values.networkPolicy.postgresql.to }}
  to:
    {{- toYaml . | nindent 4 }}
  {{- end }}
{{- end }}
{{- end -}}

{{/* Where the catalog's users connect: PgBouncer when it is on, else the server. */}}
{{- define "limnos.egressPg" -}}
{{- if .Values.pgbouncer.enabled }}
- to:
    {{- include "limnos.peer" (list . "pgbouncer") | nindent 4 }}
  ports: [{port: 6432}]
{{- else }}
{{- include "limnos.egressPgServer" . }}
{{- end }}
{{- end -}}

{{- define "limnos.egressS3" -}}
{{- if .Values.s3.enabled }}
- to:
    {{- include "limnos.peer" (list . "s3") | nindent 4 }}
  ports: [{port: 9000}]
{{- else }}
- ports: [{port: {{ include "limnos.s3Endpoint" . | splitList ":" | last | int | default 80 }}}]
  {{- with .Values.networkPolicy.s3.to }}
  to:
    {{- toYaml . | nindent 4 }}
  {{- end }}
{{- end }}
{{- end -}}

{{/* Head of one component's NetworkPolicy; call with (list $ "component"). */}}
{{- define "limnos.npMeta" -}}
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: {{ include "limnos.fullname" (index . 0) }}-{{ index . 1 }}
  labels:
    {{- include "limnos.labels" . | nindent 4 }}
spec:
  podSelector:
    matchLabels:
      {{- include "limnos.selectorLabels" . | nindent 6 }}
{{- end -}}

{{/* networkPolicy.extraFrom peers for one component, as from-list items; call with (list $ "component"). */}}
{{- define "limnos.npExtraFrom" -}}
{{- range index (index . 0).Values.networkPolicy.extraFrom (index . 1) | default list }}
        - {{ toYaml . | nindent 10 | trim }}
{{- end }}
{{- end -}}

{{/* Bytes in a Kubernetes quantity (10Gi, 500M, 1e9, 1073741824) or a DuckDB size (768MiB, 2GB), as digits. */}}
{{- define "limnos.bytes" -}}
{{- if or (kindIs "float64" .) (kindIs "int" .) (kindIs "int64" .) -}}
{{- printf "%.0f" (float64 .) -}}
{{- else -}}
{{- $s := toString . -}}
{{- $n := $s -}}
{{- $f := 1 -}}
{{- $len := 0 -}}
{{- $units := dict "Ki" 1024 "Mi" 1048576 "Gi" 1073741824 "Ti" 1099511627776 "k" 1000 "M" 1000000 "G" 1000000000 "T" 1000000000000 -}}
{{- $units = merge $units (dict "B" 1 "KB" 1000 "MB" 1000000 "GB" 1000000000 "TB" 1000000000000 "KiB" 1024 "MiB" 1048576 "GiB" 1073741824 "TiB" 1099511627776) -}}
{{- range $u, $m := $units -}}
{{- if and (hasSuffix $u $s) (gt (len $u) $len) -}}{{- $n = trimSuffix $u $s -}}{{- $f = $m -}}{{- $len = len $u -}}{{- end -}}
{{- end -}}
{{- if not (regexMatch "^[0-9]+(\\.[0-9]+)?([eE][+-]?[0-9]+)?$" $n) -}}
{{- fail (printf "%q is not a quantity of bytes such as 10Gi" $s) -}}
{{- end -}}
{{- printf "%.0f" (mulf (float64 $n) $f | floor) -}}
{{- end -}}
{{- end -}}

{{/* DuckDB memory_limit for a container memory limit: 75% of it, as server.py derives it. */}}
{{- define "limnos.memoryLimit" -}}
{{- printf "%dMiB" (div (mul (include "limnos.bytes" . | int64) 3) 4194304) -}}
{{- end -}}

{{/* Whole CPUs in a Kubernetes CPU quantity such as 250m, 1500m, 2, 1.5 or "1e1", rounded down, at least 1. */}}
{{- define "limnos.cpuThreads" -}}
{{- if or (kindIs "float64" .) (kindIs "int" .) (kindIs "int64" .) -}}
{{- max 1 (float64 . | floor | int64) -}}
{{- else -}}
{{- $c := toString . -}}
{{- if not (regexMatch "^[0-9]+(\\.[0-9]+)?([eE][+-]?[0-9]+)?m?$" $c) -}}
{{- fail (printf "%q is not a CPU quantity such as 2 or 500m" $c) -}}
{{- end -}}
{{- if hasSuffix "m" $c -}}
{{- max 1 (div (trimSuffix "m" $c | float64 | floor | int64) 1000) -}}
{{- else -}}
{{- max 1 (float64 $c | floor | int64) -}}
{{- end -}}
{{- end -}}
{{- end -}}
