package com.demo.mcp.kubernetes.config;

import com.demo.mcp.kubernetes.service.KubernetesToolService;
import org.springframework.ai.tool.ToolCallbackProvider;
import org.springframework.ai.tool.method.MethodToolCallbackProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class McpToolConfiguration {

  @Bean
  public ToolCallbackProvider kubernetesTools(KubernetesToolService kubernetesToolService) {
    return MethodToolCallbackProvider.builder().toolObjects(kubernetesToolService).build();
  }
}
