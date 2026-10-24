package io.camunda.demo;

import io.camunda.client.CamundaClient;
import io.camunda.process.test.api.CamundaAssert;
import io.camunda.process.test.api.CamundaProcessTestContext;
import io.camunda.process.test.api.CamundaSpringProcessTest;
import io.camunda.process.test.api.TestDeployment;
import io.camunda.process.test.api.assertions.ProcessInstanceSelectors;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.test.context.SpringBootTest;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        classes = TestProcessTest.TestApplication.class,
        properties = {
                "camunda.process-test.runtime-mode=remote"
        })
@CamundaSpringProcessTest
class TestProcessTest {

    @Autowired
    private CamundaClient camundaClient;

    @Autowired
    private CamundaProcessTestContext processTestContext;

    @Test
    @TestDeployment(resources = "SimpleProcess.bpmn")
    void startsOnMessageAndCompletesUserTask() {
        var publishResponse = camundaClient.newPublishMessageCommand()
                .messageName("TEST-MSG")
                .withoutCorrelationKey()
                .messageId(UUID.randomUUID().toString())
                .timeToLive(Duration.ofMinutes(1))
                .send()
                .join();

        assertThat(publishResponse.getMessageKey()).isPositive();
        CamundaAssert.assertThat(ProcessInstanceSelectors.byProcessId("SimpleProcess"))
                .isActive()
                .hasActiveElements("task-1");

        processTestContext.completeUserTask("task-1");

        CamundaAssert.assertThat(ProcessInstanceSelectors.byProcessId("SimpleProcess"))
                .isCompleted()
                .hasCompletedElementsInOrder("StartEvent_1", "task-1", "Event_1i6w93t");
    }

    @SpringBootConfiguration
    static class TestApplication {}
}
