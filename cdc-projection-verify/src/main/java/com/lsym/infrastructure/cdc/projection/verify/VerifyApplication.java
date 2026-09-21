package com.lsym.infrastructure.cdc.projection.verify;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.transaction.annotation.EnableTransactionManagement;

/**
 * CDC 投影框架接入验证程序启动类。
 *
 * <p>同时启用 MQ 生产者（灌入行变更事件）与消费者（CDC 投影消费入口）。
 * MQ 消费者由 starter 的 <code>CdcProjectionMqAutoConfiguration</code> 自动装配，
 * 需在 <code>lsym.cdc.projection.consumer</code> 下配置 <code>endpoints</code> 与
 * <code>mq-enabled=true</code>（默认开启）；未配置接入点时消费者不启动，
 * 可用 <code>/verify/register-direct</code> 绕过 MQ 直接驱动登记链路。</p>
 *
 * @author lsym
 */
@SpringBootApplication
@EnableTransactionManagement
public class VerifyApplication {

    /**
     * 启动验证程序。
     *
     * @param args 启动参数
     */
    public static void main(String[] args) {
        SpringApplication.run(VerifyApplication.class, args);
    }
}
