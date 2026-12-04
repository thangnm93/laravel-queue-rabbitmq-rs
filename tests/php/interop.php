<?php

/*
 * Drives the real vladimir-yuldashev/laravel-queue-rabbitmq v15.0.2 against the test broker, through its own
 * connector, with the package's default settings (lazy AMQPLazyConnection, no connection or queue options) or
 * with extra queue options.
 *
 * Usage: php interop.php <action> <queue> [variant]
 *   variant: default | options (prioritize_delayed, reroute_failed, queue_max_priority 4) | quorum
 */

require __DIR__.'/vendor/autoload.php';

use Illuminate\Container\Container;
use Illuminate\Events\Dispatcher;
use PhpAmqpLib\Connection\AMQPLazyConnection;
use VladimirYuldashev\LaravelQueueRabbitMQ\Queue\Connectors\RabbitMQConnector;
use VladimirYuldashev\LaravelQueueRabbitMQ\Queue\Jobs\RabbitMQJob;
use VladimirYuldashev\LaravelQueueRabbitMQ\Queue\RabbitMQQueue;

[, $action, $name] = $argv + [null, null, null];
$variant = $argv[3] ?? 'default';

$queueOptions = ['job' => RabbitMQJob::class];
if ($variant === 'options') {
    $queueOptions += ['prioritize_delayed' => true, 'queue_max_priority' => 4, 'reroute_failed' => true];
}
if ($variant === 'quorum') {
    $queueOptions += ['quorum' => true];
}

$config = [
    'driver' => 'rabbitmq',
    'queue' => $name,
    'connection' => AMQPLazyConnection::class,
    'hosts' => [[
        'host' => getenv('RABBITMQ_HOST') ?: '127.0.0.1',
        'port' => getenv('RABBITMQ_PORT') ?: 5672,
        'user' => getenv('RABBITMQ_USER') ?: 'guest',
        'password' => getenv('RABBITMQ_PASSWORD') ?: 'guest',
        'vhost' => '/',
    ]],
    'options' => [
        'queue' => $queueOptions,
    ],
    'worker' => RabbitMQQueue::class,
];

$container = new Container;
Container::setInstance($container);
$events = new Dispatcher($container);
/** @var RabbitMQQueue $queue */
$queue = (new RabbitMQConnector($events))->connect($config);
$queue->setContainer($container);
$queue->setConnectionName('rabbitmq');

/** Call a protected method of the package's queue, as its own code would. */
function call(RabbitMQQueue $queue, string $method, array $args = [])
{
    $reflection = new ReflectionMethod($queue, $method);
    $reflection->setAccessible(true);

    return $reflection->invokeArgs($queue, $args);
}

$result = ['action' => $action, 'queue' => $name, 'variant' => $variant];

switch ($action) {
    case 'declare':
        // What a PHP app does: push (declares the queue), and push with a delay (declares the delay queue).
        $queue->pushRaw(json_encode(['id' => 'php-main', 'job' => 'x', 'data' => ['from' => 'php']]), $name);
        $queue->laterRaw(20, json_encode(['id' => 'php-delayed', 'job' => 'x']), $name);
        $result['queues'] = [$name, $name.'.delay.20000'];
        break;

    case 'redeclare':
        // Declare the queue and its delay queue again with the arguments PHP computes. The broker answers
        // PRECONDITION_FAILED when they differ from what is there, so success proves equivalence.
        $queue->declareQueue($name, true, false, call($queue, 'getQueueArguments', [$name]));
        $queue->declareQueue($name.'.delay.20000', true, false, call($queue, 'getDelayQueueArguments', [$name, 20000]));
        $result['redeclared'] = true;
        break;

    case 'read':
        $job = $queue->pop($name);
        $result['found'] = $job !== null;
        if ($job) {
            $result += ['id' => $job->getJobId(), 'attempts' => $job->attempts(), 'body' => $job->getRawBody()];
            $job->delete();
        }
        break;

    case 'release':
        $job = $queue->pop($name);
        $result['found'] = $job !== null;
        if ($job) {
            $result += ['id' => $job->getJobId(), 'attempts' => $job->attempts()];
            $job->release(0);
        }
        break;

    case 'fail':
        $job = $queue->pop($name);
        $result['found'] = $job !== null;
        if ($job) {
            $result += ['id' => $job->getJobId(), 'attempts' => $job->attempts()];
            $job->fail(new RuntimeException('interop'));
        }
        break;

    case 'push':
        $queue->pushRaw(json_encode(['id' => 'php-pushed', 'job' => 'x']), $name);
        $queue->laterRaw(20, json_encode(['id' => 'php-delayed-2', 'job' => 'x']), $name);
        $result['pushed'] = true;
        break;

    case 'size':
        $result['size'] = $queue->size($name);
        break;

    default:
        fwrite(STDERR, "unknown action {$action}\n");
        exit(2);
}

$queue->close();
echo json_encode($result), "\n";
