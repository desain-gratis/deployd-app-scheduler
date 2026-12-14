package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"time"

	schedulerapi "github.com/desain-gratis/common/delivery/scheduler-api"
)

func sendInvoice(ctx context.Context, input any) (any, error) {
	taskExec := schedulerapi.GetTaskExecutionView(ctx).TaskDefinition()
	log := schedulerapi.GetLogger(ctx)

	log.Info(fmt.Sprintf("The task sendInvoice(): %v triggered! Scheduled run at %v with input: %v !", taskExec.Id, taskExec.ScheduledRunAt.Truncate(1*time.Second), taskExec.Input))

	return "BERHAZIL", nil
}

func longRunning(ctx context.Context, input any) (any, error) {
	taskExec := schedulerapi.GetTaskExecutionView(ctx).TaskDefinition()
	log := schedulerapi.GetLogger(ctx)

	durationSec := 5 * 60

	for i := range durationSec {
		err := ctx.Err()
		if err != nil {
			log.Error(fmt.Sprintf("I've been cancelled ma boyx: %v", err.Error()))

			// if cancelled because of shutdown, user can still see this (graceful handling)
			// if cancelled because of user cancel, this will not be returned to statemachine

			// in this case, we just forward the error (so will be retried)

			// get the actual cause
			// so that the harness knew how to handle (eg. whether it's cancelled or interrupted)
			cause := context.Cause(ctx)

			return nil, errors.Join(err, cause)
		}

		log.Info(fmt.Sprintf("This is a long running task id=%v schedule=%v count=%v", taskExec.Id, taskExec.ScheduledRunAt.Truncate(1*time.Second), i+1))
		time.Sleep(1 * time.Second)
	}

	return "LONG LONG MAN", nil
}

func echoReverse(ctx context.Context, input any) (any, error) {
	log := schedulerapi.GetLogger(ctx)

	b, ok := input.(string)
	if !ok {
		return "Not a byte", nil
	}

	runes := []rune(string(b))
	for i, j := 0, len(runes)-1; i < j; i, j = i+1, j-1 {
		runes[i], runes[j] = runes[j], runes[i]
	}

	output := string(runes)

	log.Info(fmt.Sprintf("The task echoReverse(): triggered! result: %v", output))

	return output, nil
}

func testError(ctx context.Context, input any) (any, error) {
	time.Sleep(5 * time.Second)
	return nil, fmt.Errorf("testError: %w", schedulerapi.ErrRetryable)
}

func maybeError(ctx context.Context, input any) (any, error) {
	time.Sleep(5 * time.Second)
	value := rand.Intn(100)
	if value <= 70 {
		return "ZUCCESS", nil
	} else if value <= 95 {
		return nil, fmt.Errorf("retryable error: %w", schedulerapi.ErrRetryable)
	}

	return nil, fmt.Errorf("non retryable error")
}
