package br.com.sismico.kafka_single_dlt_topic.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationListener;
import org.springframework.context.event.ContextRefreshedEvent;
import org.springframework.stereotype.Component;
import org.springframework.util.ReflectionUtils;

import java.lang.reflect.Method;
import java.util.HashMap;
import java.util.Map;

@Component
public class DlqRouter implements ApplicationListener<ContextRefreshedEvent> {

    private static final Logger logger = LoggerFactory.getLogger(DlqRouter.class);

    private final Map<String, Method> handlerMethods = new HashMap<>();
    private final Map<Method, Object> handlerBeans = new HashMap<>();
    private final ApplicationContext applicationContext;
    private final ObjectMapper objectMapper;

    public DlqRouter(ApplicationContext applicationContext, ObjectMapper objectMapper) {
        this.applicationContext = applicationContext;
        this.objectMapper = objectMapper;
    }

    @Override
    public void onApplicationEvent(ContextRefreshedEvent event) {
        logger.debug("Context refreshed, scanning for @DlqMessageHandler methods...");
        String[] beanNames = applicationContext.getBeanNamesForAnnotation(Component.class);
        for (String beanName : beanNames) {
            Object bean = applicationContext.getBean(beanName);
            ReflectionUtils.doWithMethods(bean.getClass(), method -> {
                if (method.isAnnotationPresent(DlqMessageHandler.class)) {
                    DlqMessageHandler annotation = method.getAnnotation(DlqMessageHandler.class);
                    String discriminatorField = annotation.discriminatorField();
                    handlerMethods.put(discriminatorField, method);
                    handlerBeans.put(method, bean);
                    logger.info("Found DLQ handler: method [{}] for discriminator field [{}]", method.getName(), discriminatorField);
                }
            });
        }
    }

    public void route(Object message) {
        if (!(message instanceof Map<?, ?> messageMap)) {
            logger.warn("Received DLQ message is not a Map: {}", message);
            return;
        }

        for (Map.Entry<String, Method> entry : handlerMethods.entrySet()) {
            if (messageMap.containsKey(entry.getKey())) {
                invokeHandler(messageMap, entry.getValue(), message);
                return;
            }
        }
        logger.warn("No DLQ handler found for message: {}", message);
    }

    private void invokeHandler(Map<?, ?> messageMap, Method handlerMethod, Object originalMessage) {
        Object handlerBean = handlerBeans.get(handlerMethod);
        Class<?>[] paramTypes = handlerMethod.getParameterTypes();

        if (paramTypes.length != 1) {
            logger.warn("DLQ handler method {} has an unexpected number of parameters. Expected 1, found {}", handlerMethod.getName(), paramTypes.length);
            return;
        }

        try {
            Object payload = objectMapper.convertValue(messageMap, paramTypes[0]);
            ReflectionUtils.invokeMethod(handlerMethod, handlerBean, payload);
        } catch (Exception e) {
            logger.error("Error invoking DLQ handler method {} for message {}", handlerMethod.getName(), originalMessage, e);
        }
    }
}
