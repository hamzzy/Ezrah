import { PipelineRepository } from '../database/pipeline.repository';
import { MetricsService } from './metrics.service';

describe('MetricsService', () => {
  it('renders bounded application metrics and durable outbox age', async () => {
    const repository = {
      oldestUnpublishedOutboxAgeSeconds: jest.fn().mockResolvedValue(12.5),
    };
    const metrics = new MetricsService(
      repository as unknown as PipelineRepository,
    );

    metrics.recordOutboxPublish('success');
    metrics.recordOutboxPublish('failure');
    metrics.recordConsumerFailure('IDENTITY_VERIFICATION', 'processing_error');
    metrics.recordDlqWrite('IDENTITY_VERIFICATION', 'processing_error');
    metrics.recordCallbackAttempt('timeout');
    metrics.observeStepDuration('CREDENTIAL_SIGNING', 'success', 250);

    const output = await metrics.render();

    expect(output).toContain(
      'credential_pipeline_outbox_publish_total{outcome="success"',
    );
    expect(output).toContain(
      'credential_pipeline_outbox_publish_total{outcome="failure"',
    );
    expect(output).toContain(
      'credential_pipeline_outbox_oldest_unpublished_age_seconds{process_role=',
    );
    expect(output).toContain(' 12.5');
    expect(output).toContain(
      'credential_pipeline_kafka_consumer_failures_total{consumer="IDENTITY_VERIFICATION",reason="processing_error"',
    );
    expect(output).toContain(
      'credential_pipeline_kafka_dlq_writes_total{step="IDENTITY_VERIFICATION",reason="processing_error"',
    );
    expect(output).toContain(
      'credential_pipeline_callback_attempts_total{outcome="timeout"',
    );
    expect(output).toContain('credential_pipeline_step_duration_seconds_sum{');
    expect(output).toContain('step="CREDENTIAL_SIGNING",outcome="success"');
  });
});
