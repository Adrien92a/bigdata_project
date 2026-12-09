helm repo add ide https://inseefrlab.github.io/helm-charts-interactive-services

cat << EOF > ./values.yaml
service:
  image:
    pullPolicy: IfNotPresent
    version: inseefrlab/onyxia-vscode-pyspark:py3.14.7-spark4.3.0
    custom:
      enabled: false
      version: inseefrlab/onyxia-vscode-pyspark:py3.13.15-spark4.1.1
spark:
  ui: true
  hostname: user-a-alexandrov-ece-911715-spark.lab.adm.adaltas.cloud
  default: true
  disabledCertChecking: false
  userConfig:
    spark.dynamicAllocation.enabled: "true"
    spark.dynamicAllocation.initialExecutors: "1"
    spark.dynamicAllocation.minExecutors: "1"
    spark.dynamicAllocation.maxExecutors: "10"
    spark.executor.memory: 2g
    spark.driver.memory: 2g
    spark.dynamicAllocation.executorAllocationRatio: "1"
    spark.dynamicAllocation.shuffleTracking.enabled: "true"
    spark.hadoop.fs.s3a.bucket.all.committer.magic.enabled: "true"
resources:
  requests:
    cpu: 1000m
    memory: 400Mi
  limits:
    cpu: 4000m
    memory: 3800Mi
persistence:
  enabled: true
  size: 10Gi
init:
  regionInit: ""
  personalInit: ""
  personalInitArgs: ""
extraEnvVars: []
kubernetes:
  enabled: true
  role: admin
vault:
  enabled: true
  token: "<REDACTED>"
  url: https://vault.adm.adaltas.cloud
  mount: onyxia-kv
  directory: user-a-alexandrov-ece
  secret: "<REDACTED>"
s3:
  enabled: true
  accessKeyId: "<REDACTED>"
  endpoint: s3.seaweedfs.adm.adaltas.cloud
  defaultRegion: us-east-1
  secretAccessKey: "<REDACTED>"
  sessionToken: "<REDACTED>"
  pathStyleAccess: true
  workingDirectoryPath: ""
git:
  enabled: true
  name: Adrien92a
  email: adrien.alexandrov@edu.ece.fr
  cache: "0"
  token: "<REDACTED>"
  repository: ""
  branch: ""
ai:
  enabled: false
  selectedModel: ""
  providers: []
networking:
  user:
    enabled: false
    port: 5000
    ports: []
discovery:
  hive: true
  mlflow: true
  metaflow: true
  chromadb: true
  milvus: true
  postgresql: true
security:
  password: "<REDACTED>"
  networkPolicy:
    enabled: false
    from: []
nodeSelector: {}
openshiftSCC:
  enabled: false
  scc: anyuid
ingress:
  enabled: true
  hostname: user-a-alexandrov-ece-911715-0.lab.adm.adaltas.cloud
  userHostname: user-a-alexandrov-ece-911715-user.lab.adm.adaltas.cloud
  ingressClassName: nginx
  useCertManager: false
  certManagerClusterIssuer: ""
route:
  enabled: false
  hostname: user-a-alexandrov-ece-911715-0.lab.adm.adaltas.cloud
  userHostname: user-a-alexandrov-ece-911715-user.lab.adm.adaltas.cloud
repository:
  pipRepository: ""
  condaRepository: ""
proxy:
  enabled: false
  httpProxy: ""
  httpsProxy: ""
  noProxy: ""
startupProbe:
  failureThreshold: 60
  initialDelaySeconds: 10
  periodSeconds: 10
  successThreshold: 1
  timeoutSeconds: 2
tolerations: []
userPreferences:
  darkMode: false
  language: fr
  aiAssistant:
    enabled: false
    model: ""
    provider: ""
    apiBase: ""
    apiKey: ""
global:
  suspend: false
certificates:
  cacerts: ""
  pathToCaBundle: /usr/local/share/ca-certificates/
message:
  fr: ""
  en: ""
runtimeClassName: ""

EOF

helm install vscode-pyspark-911715 ide/vscode-pyspark -f values.yaml