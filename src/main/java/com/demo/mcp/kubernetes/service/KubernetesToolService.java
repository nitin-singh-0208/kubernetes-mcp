package com.demo.mcp.kubernetes.service;

import io.fabric8.kubernetes.api.model.Container;
import io.fabric8.kubernetes.api.model.ContainerStatus;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodSpec;
import io.fabric8.kubernetes.api.model.PodStatus;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.net.ssl.SSLHandshakeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.tool.annotation.Tool;
import org.springframework.ai.tool.annotation.ToolParam;
import org.springframework.stereotype.Service;

@Service
public class KubernetesToolService {

  private static final Logger log = LoggerFactory.getLogger(KubernetesToolService.class);

  private static final String CLUSTER_UNREACHABLE =
      "Could not reach the Kubernetes cluster — check that your current kubeconfig context points to a running cluster";

  private static final int MAX_LOG_CHARS = 8000;

  private final KubernetesClient client;

  public KubernetesToolService(KubernetesClient client) {
    this.client = client;
  }

  @Tool(
      name = "list_pods",
      description = "Lists pods in the configured Kubernetes cluster, optionally scoped to a single namespace.")
  public String listPods(
      @ToolParam(
              description = "Kubernetes namespace to scope the listing. Leave blank to list pods in all namespaces.",
              required = false)
          String namespace) {
    try {
      List<Pod> pods =
          isBlank(namespace)
              ? client.pods().inAnyNamespace().list().getItems()
              : client.pods().inNamespace(namespace.trim()).list().getItems();

      if (pods == null || pods.isEmpty()) {
        return isBlank(namespace)
            ? "No pods found in the cluster."
            : "No pods found in namespace '" + namespace.trim() + "'.";
      }

      pods.sort(
          Comparator.comparing((Pod p) -> safeString(metadataNamespace(p)))
              .thenComparing(p -> safeString(metadataName(p))));

      StringBuilder sb = new StringBuilder();
      for (Pod pod : pods) {
        sb.append(formatPodLine(pod)).append('\n');
      }
      return sb.toString().trim();
    } catch (KubernetesClientException e) {
      log.debug("list_pods KubernetesClientException", e);
      if (isLikelyUnreachable(e)) {
        return CLUSTER_UNREACHABLE;
      }
      return "Unable to list pods from the Kubernetes API: " + briefMessage(e);
    } catch (Exception e) {
      log.debug("list_pods unexpected exception", e);
      if (isLikelyUnreachable(e)) {
        return CLUSTER_UNREACHABLE;
      }
      return "Unable to list pods: " + briefMessage(e);
    }
  }

  @Tool(
      name = "get_logs",
      description =
          "Fetches recent container logs for a pod in the configured Kubernetes cluster. "
              + "Specify the container name for multi-container pods.")
  public String getLogs(
      @ToolParam(description = "Name of the pod whose logs should be fetched.", required = true) String podName,
      @ToolParam(
              description = "Kubernetes namespace containing the pod. Defaults to 'default' when omitted.",
              required = false)
          String namespace,
      @ToolParam(
              description = "Container name within the pod. Required only when the pod has multiple containers.",
              required = false)
          String containerName,
      @ToolParam(
              description = "Maximum number of log lines to return from the end of the log. Defaults to 100.",
              required = false)
          Integer tailLines) {
    try {
      if (isBlank(podName)) {
        return "The podName parameter is required and cannot be blank.";
      }

      String ns = isBlank(namespace) ? "default" : namespace.trim();
      int lines = tailLines == null ? 100 : Math.max(1, tailLines);

      String rawLog;
      if (isBlank(containerName)) {
        rawLog =
            client
                .pods()
                .inNamespace(ns)
                .withName(podName.trim())
                .tailingLines(lines)
                .getLog();
      } else {
        rawLog =
            client
                .pods()
                .inNamespace(ns)
                .withName(podName.trim())
                .inContainer(containerName.trim())
                .tailingLines(lines)
                .getLog();
      }

      if (rawLog == null) {
        rawLog = "";
      }

      return capLogOutput(rawLog);
    } catch (KubernetesClientException e) {
      log.debug("get_logs KubernetesClientException", e);
      if (isNotFound(e)) {
        String ns = isBlank(namespace) ? "default" : namespace.trim();
        return "Pod '" + podName.trim() + "' not found in namespace '" + ns + "'";
      }
      if (isLikelyUnreachable(e)) {
        return CLUSTER_UNREACHABLE;
      }
      return "Unable to fetch pod logs from the Kubernetes API: " + briefMessage(e);
    } catch (Exception e) {
      log.debug("get_logs unexpected exception", e);
      if (isLikelyUnreachable(e)) {
        return CLUSTER_UNREACHABLE;
      }
      return "Unable to fetch pod logs: " + briefMessage(e);
    }
  }

  private static String capLogOutput(String rawLog) {
    if (rawLog.length() <= MAX_LOG_CHARS) {
      return rawLog;
    }

    String notice =
        "[Log output truncated to ~"
            + MAX_LOG_CHARS
            + " characters to avoid flooding the model context.]\n\n";
    int budget = Math.max(0, MAX_LOG_CHARS - notice.length());
    String tail = rawLog.substring(rawLog.length() - budget);
    return notice + tail;
  }

  private static String formatPodLine(Pod pod) {
    String ns = safeString(metadataNamespace(pod));
    String name = safeString(metadataName(pod));
    String phase = pod.getStatus() != null && pod.getStatus().getPhase() != null
        ? pod.getStatus().getPhase()
        : "Unknown";
    String ready = readyString(pod);
    long restarts = restartCount(pod);
    String age = ageString(pod);

    return ns
        + " | "
        + name
        + " | "
        + phase
        + " | "
        + ready
        + " | "
        + restarts
        + " | "
        + age;
  }

  private static String metadataNamespace(Pod pod) {
    return pod.getMetadata() != null ? pod.getMetadata().getNamespace() : "";
  }

  private static String metadataName(Pod pod) {
    return pod.getMetadata() != null ? pod.getMetadata().getName() : "";
  }

  private static String readyString(Pod pod) {
    PodSpec spec = pod.getSpec();
    PodStatus status = pod.getStatus();
    List<Container> containers =
        spec != null && spec.getContainers() != null ? spec.getContainers() : List.of();
    int total = containers.size();
    if (total == 0) {
      return "0/0";
    }

    Map<String, ContainerStatus> byName = Map.of();
    if (status != null && status.getContainerStatuses() != null) {
      byName =
          status.getContainerStatuses().stream()
              .filter(cs -> cs.getName() != null)
              .collect(
                  Collectors.toMap(ContainerStatus::getName, Function.identity(), (a, b) -> a));
    }

    int ready = 0;
    for (Container c : containers) {
      ContainerStatus cs = byName.get(c.getName());
      if (cs != null && Boolean.TRUE.equals(cs.getReady())) {
        ready++;
      }
    }

    return ready + "/" + total;
  }

  private static long restartCount(Pod pod) {
    PodStatus status = pod.getStatus();
    if (status == null) {
      return 0;
    }

    long sum = 0;
    sum += sumRestartCount(status.getContainerStatuses());
    sum += sumRestartCount(status.getInitContainerStatuses());
    sum += sumRestartCount(status.getEphemeralContainerStatuses());
    return sum;
  }

  private static long sumRestartCount(List<ContainerStatus> statuses) {
    if (statuses == null) {
      return 0;
    }
    long sum = 0;
    for (ContainerStatus cs : statuses) {
      if (cs != null && cs.getRestartCount() != null) {
        sum += cs.getRestartCount();
      }
    }
    return sum;
  }

  private static String ageString(Pod pod) {
    try {
      if (pod.getMetadata() == null) {
        return "unknown";
      }
      String ts = pod.getMetadata().getCreationTimestamp();
      if (isBlank(ts)) {
        return "unknown";
      }
      Instant created = Instant.parse(ts.trim());
      Duration d = Duration.between(created, Instant.now());
      if (d.isNegative()) {
        d = Duration.ZERO;
      }
      return formatAge(d);
    } catch (Exception ex) {
      return "unknown";
    }
  }

  private static String formatAge(Duration d) {
    long seconds = Math.max(0, d.getSeconds());
    long days = seconds / 86400;
    if (days > 0) {
      return days + "d";
    }
    long hours = seconds / 3600;
    if (hours > 0) {
      return hours + "h";
    }
    long minutes = seconds / 60;
    if (minutes > 0) {
      return minutes + "m";
    }
    long s = Math.max(1, seconds);
    return s + "s";
  }

  private static boolean isNotFound(KubernetesClientException e) {
    return e.getCode() == 404;
  }

  private static boolean isLikelyUnreachable(Throwable t) {
    Throwable cur = t;
    while (cur != null) {
      if (cur instanceof UnknownHostException) {
        return true;
      }
      if (cur instanceof ConnectException) {
        return true;
      }
      if (cur instanceof SocketTimeoutException) {
        return true;
      }
      if (cur instanceof SSLHandshakeException) {
        return true;
      }

      String msg = Objects.toString(cur.getMessage(), "").toLowerCase(Locale.ROOT);
      if (msg.contains("connection refused")) {
        return true;
      }
      if (msg.contains("timed out") || msg.contains("timeout")) {
        return true;
      }
      if (msg.contains("i/o error")) {
        return true;
      }
      if (msg.contains("connection reset")) {
        return true;
      }

      cur = cur.getCause();
    }

    if (t instanceof KubernetesClientException kce) {
      int code = kce.getCode();
      if (code == 0) {
        return true;
      }
    }

    return false;
  }

  private static String briefMessage(Throwable t) {
    String msg = Objects.toString(t.getMessage(), "").trim();
    if (msg.isEmpty()) {
      return t.getClass().getSimpleName();
    }
    if (msg.length() > 500) {
      return msg.substring(0, 500) + "...";
    }
    return msg;
  }

  private static boolean isBlank(String s) {
    return s == null || s.isBlank();
  }

  private static String safeString(String s) {
    return s == null ? "" : s;
  }
}
