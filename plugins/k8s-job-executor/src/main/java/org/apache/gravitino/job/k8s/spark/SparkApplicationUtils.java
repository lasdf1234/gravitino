/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.gravitino.job.k8s.spark;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.fabric8.kubernetes.api.model.GenericKubernetesResource;
import io.fabric8.kubernetes.api.model.GenericKubernetesResourceBuilder;
import io.fabric8.kubernetes.api.model.Secret;
import io.fabric8.kubernetes.api.model.SecretBuilder;
import io.fabric8.kubernetes.client.dsl.base.ResourceDefinitionContext;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.connector.job.JobContext;
import org.apache.gravitino.job.JobTemplateProvider;
import org.apache.gravitino.job.SparkJobTemplate;
import org.apache.gravitino.job.k8s.K8sJobExecutorConfigs;
import org.apache.gravitino.job.k8s.K8sJobResourceUtils;
import org.apache.gravitino.secret.SecretPropertyUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Builds the SparkApplication of a Spark job, a custom resource of <a
 * href="https://github.com/apache/spark-kubernetes-operator">apache/spark-kubernetes-operator</a>
 * 0.9.x.
 *
 * <p>Credential-bearing {@code spark-conf} / {@code updater-options} entries are moved into a
 * Kubernetes Secret mounted at {@link #JOB_SECRETS_MOUNT_PATH} so they do not appear in API-visible
 * SparkApplication or Pod specs.
 */
public final class SparkApplicationUtils {

  private static final Logger LOG = LoggerFactory.getLogger(SparkApplicationUtils.class);

  /** The SparkApplication resource definition. */
  public static final ResourceDefinitionContext SPARK_APPLICATION =
      new ResourceDefinitionContext.Builder()
          .withGroup("spark.apache.org")
          .withVersion("v1")
          .withKind("SparkApplication")
          .withPlural("sparkapplications")
          .withNamespaced(true)
          .build();

  /** The label the operator sets on the pods of a SparkApplication, whose value is its name. */
  public static final String LABEL_SPARK_APP_NAME = "spark.operator/spark-app-name";

  /** The label Spark sets on its pods, whose value is the role of the pod. */
  public static final String LABEL_SPARK_ROLE = "spark-role";

  /** The {@link #LABEL_SPARK_ROLE} value of the driver pod. */
  public static final String SPARK_ROLE_DRIVER = "driver";

  /** The name Spark gives the driver container, unless a pod template renames it. */
  public static final String DRIVER_CONTAINER_NAME = "spark-kubernetes-driver";

  /** The Spark configuration that names the driver container of a job's driver pod template. */
  public static final String SPARK_DRIVER_CONTAINER_NAME =
      "spark.kubernetes.driver.podTemplateContainerName";

  /** The Spark configuration of the namespace a job runs in. */
  public static final String SPARK_NAMESPACE = "spark.kubernetes.namespace";

  private static final String SPARK_MASTER = "spark.master";
  private static final String SPARK_DEPLOY_MODE = "spark.submit.deployMode";
  private static final String CLUSTER_DEPLOY_MODE = "cluster";
  private static final String K8S_MASTER_PREFIX = "k8s://";
  private static final String SPARK_IMAGE = "spark.kubernetes.container.image";
  private static final String SPARK_DRIVER_SERVICE_ACCOUNT =
      "spark.kubernetes.authenticate.driver.serviceAccountName";
  private static final String SPARK_JARS = "spark.jars";
  private static final String SPARK_FILES = "spark.files";
  private static final String SPARK_ARCHIVES = "spark.archives";
  private static final String SPARK_DRIVER_ENV_PREFIX = "spark.kubernetes.driverEnv.";
  private static final String SPARK_EXECUTOR_ENV_PREFIX = "spark.executorEnv.";

  // The argument of a built-in job that carries the Spark configurations of the job run.
  private static final String BUILTIN_SPARK_CONF_ARGUMENT = "--spark-conf";
  private static final String UPDATER_OPTIONS_ARGUMENT = "--updater-options";
  private static final Set<String> CREDENTIAL_JSON_FLAGS =
      ImmutableSet.of(BUILTIN_SPARK_CONF_ARGUMENT, UPDATER_OPTIONS_ARGUMENT);

  /** Mount path for the per-job credential Secret inside driver/executor pods. */
  public static final String JOB_SECRETS_MOUNT_PATH = "/etc/gravitino-job-secrets";

  /** Secret data key for sensitive spark-conf JSON. Keep in sync with IcebergJobUtils. */
  public static final String SPARK_CONF_SECRET_FILE = "spark-conf.json";

  /** Secret data key for sensitive updater-options JSON. Keep in sync with IcebergJobUtils. */
  public static final String UPDATER_OPTIONS_SECRET_FILE = "updater-options.json";

  // The configurations that spark-submit decides, which a built-in job ignores in its spark_conf.
  // Keep this and SPARK_KUBERNETES_PREFIX aligned with IcebergJobUtils of the built-in jobs, whose
  // driver ignores the same configurations of spark_conf; the jobs jar can't depend on this plugin.
  private static final Set<String> SUBMIT_DECIDED_CONFIGS =
      ImmutableSet.of(SPARK_MASTER, SPARK_DEPLOY_MODE);

  // The prefix of the Kubernetes configurations, such as the namespace, the image, the service
  // account, Secrets, and volumes. Whoever can run a built-in job sets its spark_conf, so only the
  // job executor configurations and job templates may set them.
  private static final String SPARK_KUBERNETES_PREFIX = "spark.kubernetes.";

  private static final ObjectMapper MAPPER = new ObjectMapper();

  // The environment variable names that Spark passes to the executors: Spark 3.5 drops any other
  // spark.executorEnv.* key with only a warning, while the driver would still get it. Kubernetes
  // without the relaxed environment variable validation accepts the same names, except '.' and
  // the names starting with '..', which are rejected separately.
  private static final Pattern ENVIRONMENT_NAME_PATTERN =
      Pattern.compile("[-._a-zA-Z][-._a-zA-Z0-9]*");

  private static final Pattern URI_USER_INFO = Pattern.compile("(?<=://)[^/?#@]*@");

  private static final Pattern URI_QUERY_OR_FRAGMENT = Pattern.compile("[?#].*$");

  private SparkApplicationUtils() {}

  /**
   * Builds the SparkApplication of a Spark job. A built-in job, whose executable is the jobs jar on
   * the Gravitino server, runs the jar of {@link K8sJobExecutorConfigs#SPARK_BUILTIN_JOBS_JAR}
   * instead.
   *
   * <p>The environment variables of the job template are set for the driver and the executors
   * through the Spark configurations {@code spark.kubernetes.driverEnv.*} and {@code
   * spark.executorEnv.*}, which means their values are visible in the SparkApplication and in its
   * pods. They override the default Spark configurations of the job executor, and the Spark
   * configurations of the job override them, except those with a blank value, which are left unset.
   * The Spark configurations of a built-in job include those of its {@code spark_conf} parameter,
   * so that the configurations that spark-submit reads, such as {@code spark.jars}, take effect.
   *
   * <p>The operator decides the master and the deploy mode, so a job whose {@code spark.master}
   * isn't a Kubernetes master, or whose {@code spark.submit.deployMode} isn't {@code cluster}, is
   * rejected.
   *
   * @param context the context of the job run
   * @param template the runtime job template, whose resources are the URIs given in the template
   * @param configs the job executor configurations
   * @return the SparkApplication and optional credential Secret
   * @throws IllegalArgumentException if the job can't run on Kubernetes
   */
  public static Built buildSparkApplication(
      JobContext context, SparkJobTemplate template, K8sJobExecutorConfigs configs) {
    String executable = getExecutableUri(context, template, configs);
    checkClusterReachable(executable);
    template.jars().forEach(SparkApplicationUtils::checkClusterReachable);
    template.files().forEach(SparkApplicationUtils::checkClusterReachable);
    template.archives().forEach(SparkApplicationUtils::checkClusterReachable);

    // Extract credentials from the three job sources first, before assembling SparkApplication
    // sparkConf (which also carries executor wiring such as serviceAccountName).
    Map<String, String> sensitiveSparkConf = new LinkedHashMap<>();
    Map<String, String> sensitiveUpdaterOptions = new LinkedHashMap<>();
    List<String> driverArgs =
        rewriteCredentialJsonArguments(
            template.arguments(), sensitiveSparkConf, sensitiveUpdaterOptions);
    Map<String, String> publicTemplateConfigs =
        extractSensitiveFromConfigs(template.configs(), sensitiveSparkConf);

    Map<String, String> sparkConf = new TreeMap<>(configs.sparkConf());
    template
        .environments()
        .forEach(
            (name, value) -> {
              checkEnvironmentName(template, name);
              sparkConf.put(SPARK_DRIVER_ENV_PREFIX + name, value);
              sparkConf.put(SPARK_EXECUTOR_ENV_PREFIX + name, value);
            });
    // Use rewritten driverArgs so builtin --spark-conf is parsed without plaintext secrets.
    Map<String, String> jobSparkConf =
        getJobSparkConf(context, template, publicTemplateConfigs, driverArgs);
    sparkConf.putAll(jobSparkConf);
    // The operator only supports cluster mode, so a job that asks for client mode is rejected
    // rather than silently run in cluster mode.
    String deployMode = StringUtils.trimToNull(sparkConf.get(SPARK_DEPLOY_MODE));
    if (deployMode != null && !CLUSTER_DEPLOY_MODE.equalsIgnoreCase(deployMode)) {
      throw new IllegalArgumentException(
          String.format(
              "%s is set to %s by job template %s or by the k8s job executor configurations, but"
                  + " the k8s job executor only runs Spark jobs in %s mode",
              SPARK_DEPLOY_MODE, deployMode, template.name(), CLUSTER_DEPLOY_MODE));
    }
    // Likewise, a job that asks for another master, such as local[*], is rejected rather than
    // silently run on Kubernetes.
    String master = StringUtils.trimToNull(sparkConf.get(SPARK_MASTER));
    if (master != null && !master.startsWith(K8S_MASTER_PREFIX)) {
      String hint =
          template.name().startsWith(JobTemplateProvider.BUILTIN_NAME_PREFIX)
              ? " For a built-in job template, leave the spark_master parameter empty."
              : "";
      throw new IllegalArgumentException(
          String.format(
              "%s is set to %s by job template %s or by the k8s job executor configurations, but"
                  + " the k8s job executor only runs Spark jobs on Kubernetes. Leave %s unset in"
                  + " the job template and in the k8s job executor configurations.%s",
              SPARK_MASTER, master, template.name(), SPARK_MASTER, hint));
    }
    // The operator decides the master and the deploy mode.
    sparkConf.remove(SPARK_MASTER);
    sparkConf.remove(SPARK_DEPLOY_MODE);
    putIfBlank(sparkConf, SPARK_IMAGE, configs.sparkImage());
    putIfBlank(sparkConf, SPARK_DRIVER_SERVICE_ACCOUNT, configs.sparkServiceAccount());
    String namespace = namespaceOf(template, configs);
    sparkConf.put(SPARK_NAMESPACE, namespace);
    appendList(sparkConf, SPARK_JARS, template.jars());
    appendList(sparkConf, SPARK_FILES, template.files());
    appendList(sparkConf, SPARK_ARCHIVES, template.archives());
    // The resources may also come from the Spark configurations, of the job or of the executor.
    for (String key : ImmutableList.of(SPARK_JARS, SPARK_FILES, SPARK_ARCHIVES)) {
      String resources = sparkConf.get(key);
      if (StringUtils.isNotBlank(resources)) {
        checkClusterReachable(resources);
      }
    }

    String appName = K8sJobResourceUtils.resourceName(configs, context.jobId());
    Map<String, String> labels = K8sJobResourceUtils.jobLabels(context.jobId());
    Optional<Secret> credentialSecret =
        buildCredentialSecret(
            credentialSecretName(appName),
            namespace,
            labels,
            sensitiveSparkConf,
            sensitiveUpdaterOptions);
    credentialSecret.ifPresent(
        secret -> addCredentialSecretMount(sparkConf, secret.getMetadata().getName()));

    Map<String, Object> spec = new LinkedHashMap<>();
    if (StringUtils.isNotBlank(template.className())) {
      spec.put("mainClass", template.className());
    }
    // The operator takes the main resource of a Python application from pyFiles.
    spec.put(isPythonFile(executable) ? "pyFiles" : "jars", executable);
    spec.put("driverArgs", driverArgs);
    spec.put("sparkConf", sparkConf);
    spec.put("runtimeVersions", ImmutableMap.of("sparkVersion", configs.sparkVersion()));
    spec.put(
        "applicationTolerations",
        ImmutableMap.of(
            // A Gravitino job run is one execution. Restarts would also make the failed states
            // non-final, while Gravitino never changes a job's final status.
            "restartConfig", ImmutableMap.of("restartPolicy", "Never"),
            // Retain the driver pod after the application stops, so its output can be read.
            "resourceRetainPolicy", "Always",
            "resourceRetainDurationMillis", configs.sparkResourceRetainDurationMs(),
            "ttlAfterStopMillis", configs.sparkTtlAfterStopMs(),
            // The executor start timeout isn't set: the operator only checks it against the
            // minimum number of executors of instanceConfig, which isn't set either.
            "applicationTimeoutConfig",
                ImmutableMap.of(
                    "driverStartTimeoutMillis", configs.sparkDriverStartTimeoutMs(),
                    "driverReadyTimeoutMillis", configs.sparkDriverReadyTimeoutMs())));

    GenericKubernetesResource app =
        new GenericKubernetesResourceBuilder()
            .withApiVersion(SPARK_APPLICATION.getGroup() + "/" + SPARK_APPLICATION.getVersion())
            .withKind(SPARK_APPLICATION.getKind())
            .withNewMetadata()
            .withName(appName)
            .withNamespace(namespace)
            .withLabels(labels)
            .addToAnnotations(K8sJobResourceUtils.ANNOTATION_METALAKE, context.metalake())
            .endMetadata()
            .build();
    app.setAdditionalProperty("spec", spec);
    return new Built(app, credentialSecret.orElse(null));
  }

  /**
   * Returns the namespace the SparkApplication of a job is created in.
   *
   * @param template the runtime job template
   * @param configs the job executor configurations
   * @return the namespace the job template chooses, or else the namespace of the job executor
   * @throws IllegalArgumentException if the job template chooses an invalid namespace
   */
  public static String namespaceOf(SparkJobTemplate template, K8sJobExecutorConfigs configs) {
    // Only a job chooses its namespace this way. A default set in the Spark configurations of
    // the executor would silently shadow the namespace of the executor configurations. A built-in
    // job template can't choose it in its spark_conf, which ignores spark.kubernetes.*.
    String namespace = StringUtils.trimToNull(template.configs().get(SPARK_NAMESPACE));
    if (namespace == null) {
      return configs.namespace();
    }
    if (!K8sJobResourceUtils.isValidNamespace(namespace)) {
      throw new IllegalArgumentException(
          String.format(
              "%s of job template %s isn't a valid namespace name: %s",
              SPARK_NAMESPACE, template.name(), namespace));
    }
    return namespace;
  }

  /**
   * Returns the Spark configurations that a job sets itself, which override the default Spark
   * configurations of the job executor.
   *
   * <p>They are the non-sensitive configurations of the job template, and for a built-in job also
   * those of its (already rewritten) {@code spark_conf} parameter, which override them. The driver
   * of a built-in job applies its {@code spark_conf} only once it starts, too late for the
   * configurations that spark-submit reads, such as {@code spark.jars}, so they are set in the
   * SparkApplication as well. {@code spark.master} and {@code spark.submit.deployMode} there are
   * ignored, as the driver also ignores them, and so are the {@code spark.kubernetes.*}
   * configurations, which only the job executor configurations and job templates may set: whoever
   * can run a built-in job sets its {@code spark_conf}. A blank value leaves a configuration unset,
   * as it is what an optional template parameter becomes, so it doesn't override the default of the
   * job executor.
   *
   * @param publicTemplateConfigs template configs with credential keys already removed
   * @param driverArgs template arguments with credential JSON already rewritten
   */
  private static Map<String, String> getJobSparkConf(
      JobContext context,
      SparkJobTemplate template,
      Map<String, String> publicTemplateConfigs,
      List<String> driverArgs) {
    Map<String, String> jobSparkConf = new TreeMap<>();
    publicTemplateConfigs.forEach(
        (key, value) -> {
          if (StringUtils.isNotBlank(value)) {
            checkExecutorEnvironmentName(template, key);
            jobSparkConf.put(key, value);
          }
        });
    if (!template.name().startsWith(JobTemplateProvider.BUILTIN_NAME_PREFIX)) {
      return jobSparkConf;
    }

    getBuiltinSparkConf(template, driverArgs)
        .forEach(
            (key, value) -> {
              if (StringUtils.isBlank(value)) {
                return;
              }
              if (SUBMIT_DECIDED_CONFIGS.contains(key)) {
                LOG.warn(
                    "Ignored {}={} in spark_conf of job {} of built-in job template {}, as the"
                        + " Spark operator decides it",
                    key,
                    value,
                    context.jobId(),
                    template.name());
              } else if (key.startsWith(SPARK_KUBERNETES_PREFIX)) {
                // The value isn't logged, as it may name a Secret.
                LOG.warn(
                    "Ignored {} in spark_conf of job {} of built-in job template {}, as only the"
                        + " k8s job executor configurations and job templates may set {}*",
                    key,
                    context.jobId(),
                    template.name(),
                    SPARK_KUBERNETES_PREFIX);
              } else {
                checkExecutorEnvironmentName(template, key);
                jobSparkConf.put(key, value);
              }
            });
    return jobSparkConf;
  }

  private static Map<String, String> getBuiltinSparkConf(
      SparkJobTemplate template, List<String> arguments) {
    // A built-in template has the argument once. A value of another argument that equals it would
    // be followed by a value that isn't JSON, which rejects the job rather than skipping a check.
    int index = arguments.indexOf(BUILTIN_SPARK_CONF_ARGUMENT);
    if (index < 0 || index + 1 >= arguments.size()) {
      return ImmutableMap.of();
    }
    String json = arguments.get(index + 1);
    if (StringUtils.isBlank(json)) {
      return ImmutableMap.of();
    }

    Map<String, Object> parsed;
    try {
      parsed = MAPPER.readValue(json, new TypeReference<Map<String, Object>>() {});
    } catch (JsonProcessingException e) {
      throw new IllegalArgumentException(
          String.format(
              "spark_conf of built-in job template %s isn't a JSON map: %s",
              template.name(), e.getOriginalMessage()),
          e);
    }
    // The built-in jobs reject a JSON null as well.
    if (parsed == null) {
      throw new IllegalArgumentException(
          String.format(
              "spark_conf of built-in job template %s isn't a JSON map: null", template.name()));
    }
    // Parsed the way the built-in jobs parse it: a flat map whose null values are empty.
    Map<String, String> sparkConf = new LinkedHashMap<>();
    parsed.forEach(
        (key, value) -> {
          if (value instanceof Map || value instanceof List) {
            throw new IllegalArgumentException(
                String.format(
                    "spark_conf of built-in job template %s must be a flat JSON map, but %s has"
                        + " a non-scalar value",
                    template.name(), key));
          }
          sparkConf.put(key, value == null ? "" : value.toString());
        });
    return ImmutableMap.copyOf(sparkConf);
  }

  private static String getExecutableUri(
      JobContext context, SparkJobTemplate template, K8sJobExecutorConfigs configs) {
    // The executable of a built-in job template is the path of the jobs jar on the Gravitino
    // server, which is what the local job executor runs. An executable that is already reachable
    // from the cluster is kept as it is.
    if (template.name().startsWith(JobTemplateProvider.BUILTIN_NAME_PREFIX)
        && !K8sJobResourceUtils.isClusterReachable(template.executable())) {
      // The job records the executable of the template, so log the jar that actually runs. It must
      // be the same version as the jobs jar of the server, which the template comes from.
      LOG.info(
          "Job {} of built-in job template {} runs the jobs jar {} set by {} instead of {} on the"
              + " Gravitino server",
          context.jobId(),
          template.name(),
          configs.sparkBuiltinJobsJar(),
          K8sJobExecutorConfigs.SPARK_BUILTIN_JOBS_JAR,
          template.executable());
      return configs.sparkBuiltinJobsJar();
    }
    return template.executable();
  }

  // Checks the environment variable name of a spark.executorEnv.* configuration like those of the
  // environments of the template, as an invalid name would only fail the executor pods.
  private static void checkExecutorEnvironmentName(SparkJobTemplate template, String key) {
    if (key.startsWith(SPARK_EXECUTOR_ENV_PREFIX)) {
      checkEnvironmentName(template, key.substring(SPARK_EXECUTOR_ENV_PREFIX.length()));
    }
  }

  private static void checkEnvironmentName(SparkJobTemplate template, String name) {
    // Checked here, as an invalid name would otherwise only miss the executors, or fail the job
    // when the operator creates the driver pod.
    if (!ENVIRONMENT_NAME_PATTERN.matcher(name).matches()
        || ".".equals(name)
        || name.startsWith("..")) {
      throw new IllegalArgumentException(
          String.format(
              "Environment variable name '%s' of job template %s is invalid: it must match %s,"
                  + " must not be '.' and must not start with '..'",
              name, template.name(), ENVIRONMENT_NAME_PATTERN.pattern()));
    }
  }

  /**
   * Checks that a resource of the job, or each of them if it is a comma-separated list as Spark
   * accepts, is a URI that the cluster can reach rather than a path on the Gravitino server.
   */
  private static void checkClusterReachable(String resource) {
    String[] uris = resource.split(",");
    for (String uri : uris) {
      // Spark ignores an empty element of a list.
      if (uris.length > 1 && StringUtils.isBlank(uri)) {
        continue;
      }
      if (!K8sJobResourceUtils.isClusterReachable(uri)) {
        throw new IllegalArgumentException(
            String.format(
                "Resource %s of the job is a path on the Gravitino server, which the Spark job on"
                    + " Kubernetes can't reach. Use a URI reachable from the cluster instead, such"
                    + " as local:// for a file in the image, https://, s3a:// or hdfs://",
                withoutSecrets(uri.trim())));
      }
    }
  }

  /**
   * Returns a URI without its user info, query and fragment, which may carry credentials such as a
   * password or a signature, to put it in a message returned to the caller.
   */
  private static String withoutSecrets(String uri) {
    return URI_QUERY_OR_FRAGMENT
        .matcher(URI_USER_INFO.matcher(uri).replaceFirst(""))
        .replaceFirst("");
  }

  private static boolean isPythonFile(String uri) {
    // Look at the path only, the URI may carry a query or a fragment.
    String path = URI_QUERY_OR_FRAGMENT.matcher(uri).replaceFirst("");
    return path.toLowerCase(Locale.ROOT).endsWith(".py");
  }

  private static void putIfBlank(Map<String, String> sparkConf, String key, String value) {
    if (StringUtils.isBlank(sparkConf.get(key))) {
      sparkConf.put(key, value);
    }
  }

  private static void appendList(Map<String, String> sparkConf, String key, List<String> values) {
    if (values.isEmpty()) {
      return;
    }
    String joined = String.join(",", values);
    String existing = sparkConf.get(key);
    sparkConf.put(key, StringUtils.isBlank(existing) ? joined : existing + "," + joined);
  }

  /**
   * Returns the credential Secret name for a SparkApplication resource name.
   *
   * @param sparkApplicationName SparkApplication metadata name
   * @return Secret name
   */
  public static String credentialSecretName(String sparkApplicationName) {
    return sparkApplicationName + "-creds";
  }

  /**
   * SparkApplication plus optional credential Secret produced by {@link #buildSparkApplication}.
   */
  public static final class Built {
    private final GenericKubernetesResource application;
    @Nullable private final Secret credentialSecret;

    Built(GenericKubernetesResource application, @Nullable Secret credentialSecret) {
      this.application = application;
      this.credentialSecret = credentialSecret;
    }

    /**
     * Returns the SparkApplication.
     *
     * @return the SparkApplication
     */
    public GenericKubernetesResource application() {
      return application;
    }

    /**
     * Returns the credential Secret when sensitive values were extracted.
     *
     * @return the Secret, or empty
     */
    public Optional<Secret> credentialSecret() {
      return Optional.ofNullable(credentialSecret);
    }
  }

  /**
   * Returns whether a key inside {@code --spark-conf}, {@code --updater-options}, or template
   * {@code configs} looks credential-bearing. Uses {@link
   * SecretPropertyUtils#isSensitivePropertyKey(String)}, plus {@code authorization}/{@code bearer}
   * for REST catalog Bearer headers.
   */
  private static boolean isSensitiveCredentialKey(@Nullable String key) {
    if (key == null || key.isEmpty()) {
      return false;
    }
    if (SecretPropertyUtils.isSensitivePropertyKey(key)) {
      return true;
    }
    String lower = key.toLowerCase(Locale.ROOT);
    return lower.contains("authorization") || lower.contains("bearer");
  }

  /**
   * Moves credential-bearing entries from template {@code configs} (the K8s equivalent of local
   * {@code --conf}) into {@code sensitiveOut}, before SparkApplication sparkConf is assembled.
   *
   * <p>{@code spark.kubernetes.*} entries stay in the public map. Templates may set pod wiring
   * (namespace, image, service account) through configs; those are not credential bags, even when a
   * key name matches {@link SecretPropertyUtils} keywords such as {@code account}.
   *
   * @param configs template configs
   * @param sensitiveOut sink for sensitive spark-conf entries
   * @return a map of the remaining non-sensitive configs
   */
  private static Map<String, String> extractSensitiveFromConfigs(
      Map<String, String> configs, Map<String, String> sensitiveOut) {
    Map<String, String> publicConfigs = new LinkedHashMap<>();
    if (configs == null || configs.isEmpty()) {
      return publicConfigs;
    }
    configs.forEach(
        (key, value) -> {
          // Wiring via template configs — keep for SparkApplication assembly, do not Secret-ize.
          if (key != null && key.startsWith(SPARK_KUBERNETES_PREFIX)) {
            publicConfigs.put(key, value);
            return;
          }
          if (isSensitiveCredentialKey(key) && StringUtils.isNotBlank(value)) {
            sensitiveOut.put(key, value);
          } else {
            publicConfigs.put(key, value);
          }
        });
    return publicConfigs;
  }

  private static List<String> rewriteCredentialJsonArguments(
      List<String> arguments,
      Map<String, String> sensitiveSparkConf,
      Map<String, String> sensitiveUpdaterOptions) {
    if (arguments == null || arguments.isEmpty()) {
      return arguments == null ? List.of() : new ArrayList<>(arguments);
    }
    List<String> rewritten = new ArrayList<>(arguments.size());
    boolean rewriteNextJson = false;
    String pendingFlag = null;
    for (String arg : arguments) {
      if (rewriteNextJson) {
        rewriteNextJson = false;
        if (arg != null && !arg.startsWith("--")) {
          rewritten.add(
              rewriteCredentialJson(pendingFlag, arg, sensitiveSparkConf, sensitiveUpdaterOptions));
          pendingFlag = null;
          continue;
        }
        pendingFlag = null;
      }
      if (arg != null && CREDENTIAL_JSON_FLAGS.contains(arg)) {
        rewritten.add(arg);
        rewriteNextJson = true;
        pendingFlag = arg;
        continue;
      }
      if (arg != null) {
        boolean matched = false;
        for (String flag : CREDENTIAL_JSON_FLAGS) {
          String prefix = flag + "=";
          if (arg.startsWith(prefix)) {
            rewritten.add(
                flag
                    + "="
                    + rewriteCredentialJson(
                        flag,
                        arg.substring(prefix.length()),
                        sensitiveSparkConf,
                        sensitiveUpdaterOptions));
            matched = true;
            break;
          }
        }
        if (matched) {
          continue;
        }
      }
      rewritten.add(arg);
    }
    return rewritten;
  }

  private static String rewriteCredentialJson(
      String flag,
      String json,
      Map<String, String> sensitiveSparkConf,
      Map<String, String> sensitiveUpdaterOptions) {
    if (StringUtils.isBlank(json)) {
      return json;
    }
    Map<String, Object> parsed;
    try {
      parsed = MAPPER.readValue(json, new TypeReference<Map<String, Object>>() {});
    } catch (JsonProcessingException e) {
      return json;
    }
    if (parsed == null || parsed.isEmpty()) {
      return json;
    }
    Map<String, String> sensitiveSink =
        BUILTIN_SPARK_CONF_ARGUMENT.equals(flag) ? sensitiveSparkConf : sensitiveUpdaterOptions;
    Map<String, Object> publicEntries = new LinkedHashMap<>();
    boolean extracted = false;
    for (Map.Entry<String, Object> entry : parsed.entrySet()) {
      String key = entry.getKey();
      Object value = entry.getValue();
      if (value instanceof Map || value instanceof List) {
        publicEntries.put(key, value);
        continue;
      }
      String asString = value == null ? "" : value.toString();
      if (isSensitiveCredentialKey(key) && StringUtils.isNotBlank(asString)) {
        sensitiveSink.put(key, asString);
        extracted = true;
      } else {
        publicEntries.put(key, value);
      }
    }
    if (!extracted) {
      return json;
    }
    try {
      return MAPPER.writeValueAsString(publicEntries);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("Failed to rewrite " + flag + " JSON without secrets", e);
    }
  }

  private static Optional<Secret> buildCredentialSecret(
      String name,
      String namespace,
      Map<String, String> labels,
      Map<String, String> sensitiveSparkConf,
      Map<String, String> sensitiveUpdaterOptions) {
    if (sensitiveSparkConf.isEmpty() && sensitiveUpdaterOptions.isEmpty()) {
      return Optional.empty();
    }
    SecretBuilder builder =
        new SecretBuilder()
            .withNewMetadata()
            .withName(name)
            .withNamespace(namespace)
            .withLabels(labels)
            .endMetadata()
            .withType("Opaque");
    try {
      if (!sensitiveSparkConf.isEmpty()) {
        builder.addToStringData(
            SPARK_CONF_SECRET_FILE, MAPPER.writeValueAsString(sensitiveSparkConf));
      }
      if (!sensitiveUpdaterOptions.isEmpty()) {
        builder.addToStringData(
            UPDATER_OPTIONS_SECRET_FILE, MAPPER.writeValueAsString(sensitiveUpdaterOptions));
      }
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("Failed to serialize job credential Secret data", e);
    }
    return Optional.of(builder.build());
  }

  private static void addCredentialSecretMount(Map<String, String> sparkConf, String secretName) {
    sparkConf.put("spark.kubernetes.driver.secrets." + secretName, JOB_SECRETS_MOUNT_PATH);
    sparkConf.put("spark.kubernetes.executor.secrets." + secretName, JOB_SECRETS_MOUNT_PATH);
  }
}
