import { PipelineRepository } from '../database/pipeline.repository';
import { KafkaService } from '../kafka/kafka.service';
import { MetricsService } from '../metrics/metrics.service';
import { OutboxRelayService } from './outbox-relay.service';

const row = {
  id: '00000000-0000-4000-8000-000000000030',
  topic: 'credentials.pipeline-events',
  key: '00000000-0000-4000-8000-000000000031',
  payload: { type: 'REQUEST_COMPLETED' },
  claim_token: '00000000-0000-4000-8000-000000000032',
};

type Relay = (claimed: typeof row) => Promise<void>;

describe('OutboxRelayService metrics', () => {
  let repository: {
    markOutboxPublished: jest.Mock;
    releaseOutboxClaim: jest.Mock;
  };
  let kafka: { publish: jest.Mock };
  let metrics: { recordOutboxPublish: jest.Mock };
  let relay: Relay;

  beforeEach(() => {
    repository = {
      markOutboxPublished: jest.fn().mockResolvedValue(undefined),
      releaseOutboxClaim: jest.fn().mockResolvedValue(undefined),
    };
    kafka = { publish: jest.fn().mockResolvedValue(undefined) };
    metrics = { recordOutboxPublish: jest.fn() };
    const service = new OutboxRelayService(
      repository as unknown as PipelineRepository,
      kafka as unknown as KafkaService,
      metrics as unknown as MetricsService,
    );
    relay = (service as unknown as { relay: Relay }).relay.bind(service);
  });

  it('counts an acknowledged Kafka publish as success', async () => {
    await relay(row);

    expect(kafka.publish).toHaveBeenCalledWith(row.topic, row.key, row.payload);
    expect(repository.markOutboxPublished).toHaveBeenCalledWith(
      row.id,
      row.claim_token,
    );
    expect(metrics.recordOutboxPublish).toHaveBeenCalledWith('success');
    expect(repository.releaseOutboxClaim).not.toHaveBeenCalled();
  });

  it('counts a Kafka rejection as failure and releases the lease', async () => {
    jest.spyOn(console, 'error').mockImplementation();
    kafka.publish.mockRejectedValue(new Error('broker unavailable'));

    await relay(row);

    expect(metrics.recordOutboxPublish).toHaveBeenCalledWith('failure');
    expect(repository.markOutboxPublished).not.toHaveBeenCalled();
    expect(repository.releaseOutboxClaim).toHaveBeenCalledWith(
      row.id,
      row.claim_token,
    );
  });

  it('does not misclassify a database acknowledgement failure as publish failure', async () => {
    jest.spyOn(console, 'error').mockImplementation();
    repository.markOutboxPublished.mockRejectedValue(
      new Error('database unavailable'),
    );

    await relay(row);

    expect(metrics.recordOutboxPublish.mock.calls).toEqual([['success']]);
    expect(repository.releaseOutboxClaim).toHaveBeenCalledWith(
      row.id,
      row.claim_token,
    );
  });
});
