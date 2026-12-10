{{- define "operations.scope" -}}
{{- if not (regexMatch "^operations-kind-[a-f0-9]{12}$" .Release.Namespace) -}}
{{- fail "Use the disposable kind runner and a run-owned namespace." -}}
{{- end -}}
{{- end -}}

{{- define "operations.pod" -}}
automountServiceAccountToken: false
securityContext:
  runAsNonRoot: true
  runAsUser: 10001
  runAsGroup: 10001
  seccompProfile:
    type: RuntimeDefault
{{- end -}}

{{- define "operations.containerSecurity" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities:
  drop: [ALL]
{{- end -}}

{{- define "operations.databaseEnv" -}}
- name: DATABASE_URL
  valueFrom:
    secretKeyRef:
      name: {{ .secret }}
      key: url
- name: REQUIRE_DISPOSABLE_DB
  value: "true"
- name: EXPECTED_DB_SYSTEM_ID
  value: {{ .root.Values.databaseSystemId | quote }}
- name: DISPOSABLE_DB_ROLE
  value: {{ .role }}
{{- end -}}
