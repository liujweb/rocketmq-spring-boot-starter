package com.maihaoche.starter.mq.config;

import com.maihaoche.starter.mq.MQException;
import com.maihaoche.starter.mq.annotation.MQProducer;
import com.maihaoche.starter.mq.base.AbstractMQProducer;
import com.maihaoche.starter.mq.base.MessageBuilder;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.common.message.Message;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.util.TestPropertyValues;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.stereotype.Component;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class MQProducerAutoConfigurationTest {

    private AnnotationConfigApplicationContext context;

    private void prepareApplicationContextEmpty() {
        this.context = new AnnotationConfigApplicationContext();
        this.context.register(MQBaseAutoConfiguration.class, MQProducerAutoConfiguration.class);
        this.context.refresh();
    }

    private void prepareApplicationContextMissingConfigure() {
        this.context = new AnnotationConfigApplicationContext();
        this.context.register(TestProducer.class);
        MQProducerAutoConfiguration.setProducer(null);
        this.context.register(MQProducerAutoConfiguration.class);
        this.context.refresh();
    }

    private void prepareApplicationContextMissingProducerGroupConfigure() {
        this.context = new AnnotationConfigApplicationContext();
        TestPropertyValues.of("spring.rocketmq.name-server-address=127.0.0.1:9876").applyTo(this.context);
        this.context.register(TestProducer.class);
        MQProducerAutoConfiguration.setProducer(null);
        this.context.register(MQProducerAutoConfiguration.class);
        this.context.refresh();
    }

    private void prepareApplicationContextWithoutParent() {
        this.context = new AnnotationConfigApplicationContext();
        TestPropertyValues.of(
                "spring.rocketmq.name-server-address=127.0.0.1:9876",
                "rocketmq.producer-group=test-producer-group"
        ).applyTo(this.context);
        this.context.register(TestProducerNoParent.class);
        this.context.register(MQProducerAutoConfiguration.class);
        this.context.refresh();
    }

    private void prepareApplicationContext() {
        this.context = new AnnotationConfigApplicationContext();
        TestPropertyValues.of(
                "spring.rocketmq.name-server-address=127.0.0.1:9876",
                "spring.rocketmq.producer-group=test-producer-group"
        ).applyTo(this.context);
        this.context.register(TestProducer.class);
        this.context.register(MQBaseAutoConfiguration.class, MQProducerAutoConfiguration.class);
        this.context.refresh();
    }

    @AfterEach
    void close() {
        if (this.context != null) {
            this.context.close();
        }
    }


    @Test
    void testEmpty() {
        prepareApplicationContextEmpty();
        assertNull(context.getBean(DefaultMQProducer.class));
    }

    @Test
    void testMissingConfigure() {
        assertThrows(RuntimeException.class, this::prepareApplicationContextMissingConfigure);
    }

    @Test
    void testMissingPGConfigure() {
        assertThrows(RuntimeException.class, this::prepareApplicationContextMissingProducerGroupConfigure);
    }

    @Test
    void testMissingParent() {
        assertThrows(RuntimeException.class, this::prepareApplicationContextWithoutParent);
    }

    @Test
    void testProducerConfiguration() throws Exception {
        prepareApplicationContext();
        DefaultMQProducer dp = context.getBean(DefaultMQProducer.class);
        assertNotNull(dp);
        assertEquals(dp.getProducerGroup(), "test-producer-group");
        assertEquals(dp.getNamesrvAddr(), "127.0.0.1:9876");
    }



    @Component
    @MQProducer
    static class TestProducer extends AbstractMQProducer {

        @Override
        public void syncSend(Message message) throws MQException {
            super.syncSend(message);
        }

        @Override
        public void syncSendOrderly(Message message, String hashKey) throws MQException {
            super.syncSendOrderly(message, hashKey);
        }
    }

    public static void main(String[] args) {
        Message build = MessageBuilder.of(new String()).topic("some-msg-topic").build();

    }

    @Component
    @MQProducer
    static class TestProducerNoParent{




    }



}
