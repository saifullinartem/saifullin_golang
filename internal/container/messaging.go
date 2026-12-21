package container

import (
	"context"

	"github.com/saifullinartem/saifullin_golang/internal/config"
	"github.com/saifullinartem/saifullin_golang/internal/consumer/tripcommands"
	"github.com/saifullinartem/saifullin_golang/internal/infra/kafka"
	"github.com/saifullinartem/saifullin_golang/internal/usecase/trip/create"
)

func (c *Container) messaging(cfg config.Config, command *create.Command) (*kafka.TripEvents, *kafka.Consumer, error) {
	meter := c.telemetry.Metrics.Meter("tripgo/kafka")
	tracer := c.telemetry.Traces.Tracer("tripgo/kafka")
	publisher, err := kafka.NewPublisher(cfg.BrokerBrokers, tracer, meter, cfg.Retry, cfg.PublishTimeout)
	if err != nil {
		return nil, nil, err
	}
	c.publisher = publisher
	events, err := kafka.NewTripEvents(publisher, cfg.TripEventsTopic, meter, c.Logger)
	if err != nil {
		return nil, nil, err
	}
	handler, err := tripcommands.New(command, publisher, cfg.TripCommandsDLQTopic, meter, tracer, c.Logger)
	if err != nil {
		return nil, nil, err
	}
	consumer, err := kafka.NewConsumer(cfg.BrokerBrokers, cfg.TripCommandsTopic, cfg.ConsumerGroup, handler, meter, c.Logger)
	return events, consumer, err
}

func (c *Container) runConsumer(ctx context.Context, consumer *kafka.Consumer) {
	defer close(c.consumerDone)
	consumer.Run(ctx)
}
