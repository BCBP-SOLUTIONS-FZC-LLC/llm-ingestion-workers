{{- /* The env and volumes a pod of one role holds, shared by the Deployment and the nightly replay Job, so the two never differ in what they mount (IWS-12). */ -}}
{{- define "llm-ingestion-workers.env" -}}
{{- $root := .root -}}
{{- with .role -}}
# settings from values first: the fixed entries below come last and win on a duplicate name
{{- range $k, $v := $root.Values.env }}
- { name: {{ $k }}, value: {{ $v | quote }} }
{{- end }}
# the role selects the queues, the activity set and the Worker Deployment name (Ingestion Workers LLD 15)
- { name: WORKER_ROLE, value: {{ .name | quote }} }
- { name: BUILD_ID, value: {{ $root.Values.image.tag | quote }} }
- { name: TEMPORAL_ADDRESS, value: {{ required "temporal.address is required" $root.Values.temporal.address | quote }} }
- { name: TEMPORAL_NAMESPACE, value: {{ required "temporal.namespace is required" $root.Values.temporal.namespace | quote }} }
- { name: TEMPORAL_TLS_CERT_PATH, value: /var/run/temporal-tls/tls.crt }
- { name: TEMPORAL_TLS_KEY_PATH, value: /var/run/temporal-tls/tls.key }
- { name: MAX_CONCURRENT_ACTIVITIES, value: {{ .maxConcurrentActivities | quote }} }
- { name: MAX_CONCURRENT_CONTROL_ACTIVITIES, value: {{ $root.Values.worker.maxConcurrentControlActivities | quote }} }
- { name: MAX_CONCURRENT_WORKFLOW_TASKS, value: {{ $root.Values.worker.maxConcurrentWorkflowTasks | quote }} }
- { name: WORKER_SHUTDOWN_GRACE_SECONDS, value: {{ $root.Values.worker.shutdownGraceSeconds | quote }} }
- { name: PAYLOAD_CODEC_KEY_ID, value: {{ required (printf "roles[%s].codecKey.keyId is required" .name) .codecKey.keyId | quote }} }
- { name: PAYLOAD_CODEC_KEY_PATH, value: {{ printf "/var/run/codec/%s" .codecKey.keyId | quote }} }
# The root filesystem is read only and nothing mounts /tmp: temporary files (the parse
# sandbox's work directory) go to the scratch volume.
- { name: TMPDIR, value: /scratch }
{{- end }}
{{- end -}}

{{- define "llm-ingestion-workers.volumes" -}}
- { name: temporal-tls, secret: { secretName: {{ .temporalTlsSecretName }} } }
- { name: codec-key, secret: { secretName: {{ .codecKey.secretName }} } }
- name: scratch
  emptyDir:
    {{- if .scratch.medium }}
    medium: {{ .scratch.medium }}
    {{- end }}
    sizeLimit: {{ .scratch.sizeLimit }}
{{- end -}}
