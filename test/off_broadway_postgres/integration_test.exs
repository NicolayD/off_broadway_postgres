defmodule OffBroadwayPostgres.IntegrationTest do
  use ExUnit.Case, async: false

  @moduletag capture_log: true

  defmodule TestBroadway do
    use Broadway

    def start_link(opts) do
      Broadway.start_link(__MODULE__,
        name: __MODULE__,
        producer: [
          module: {OffBroadwayPostgres.Producer, opts[:producer_opts]},
          concurrency: 1
        ],
        processors: [
          default: [concurrency: 1]
        ],
        context: %{
          test_pid: opts[:test_pid]
        }
      )
    end

    @impl true
    def handle_message(_, message, %{test_pid: test_pid}) do
      send(test_pid, {:message_received, message.data})
      message
    end
  end

  setup do
    :ok = Ecto.Adapters.SQL.Sandbox.checkout(OffBroadwayPostgres.TestRepo)

    # The Broadway producer polls from its own process, so it has to share
    # this test's sandboxed connection. Shared mode requires async: false.
    Ecto.Adapters.SQL.Sandbox.mode(OffBroadwayPostgres.TestRepo, {:shared, self()})
  end

  test "producer fetches and delivers messages from PostgreSQL" do
    alias OffBroadwayPostgres.TestRepo
    alias OffBroadwayPostgres.TestSchemas.Event

    # Insert test events
    events =
      for i <- 1..5 do
        TestRepo.insert!(%Event{
          type: "test_event_#{i}",
          payload: %{"index" => i, "data" => "test"},
          inserted_at: DateTime.add(DateTime.utc_now(), -60 + i, :second)
        })
      end

    # Start Broadway
    {:ok, broadway} =
      start_supervised({
        TestBroadway,
        [
          producer_opts: [
            repo: TestRepo,
            schema: Event,
            strategy: :timestamp,
            strategy_opts: [
              column: :inserted_at,
              initial_value: DateTime.add(DateTime.utc_now(), -2, :minute)
            ],
            batch_size: 10,
            poll_interval: 100
          ],
          test_pid: self()
        ]
      })

    # Assert we receive all events
    for event <- events do
      assert_receive {:message_received, received_event}, 5_000
      assert received_event.id == event.id
      assert received_event.type == event.type
      assert received_event.payload == event.payload
    end

    # Should not receive any more messages
    refute_receive {:message_received, _}, 500

    # Verify Broadway is still running
    assert Process.alive?(broadway)
  end

  test "producer continues polling for new records" do
    alias OffBroadwayPostgres.TestRepo
    alias OffBroadwayPostgres.TestSchemas.Event

    # Start Broadway with no initial events
    {:ok, _broadway} =
      start_supervised({
        TestBroadway,
        [
          producer_opts: [
            repo: TestRepo,
            schema: Event,
            strategy: :timestamp,
            strategy_opts: [
              column: :inserted_at,
              initial_value: DateTime.utc_now()
            ],
            batch_size: 10,
            poll_interval: 50
          ],
          test_pid: self()
        ]
      })

    # Should not receive any messages initially
    refute_receive {:message_received, _}, 100

    # Insert an event
    event1 =
      TestRepo.insert!(%Event{
        type: "new_event_1",
        payload: %{"data" => "first"}
      })

    # Should receive the new event
    assert_receive {:message_received, received}, 5_000
    assert received.id == event1.id

    # Insert another event
    event2 =
      TestRepo.insert!(%Event{
        type: "new_event_2",
        payload: %{"data" => "second"}
      })

    # Should receive the second event
    assert_receive {:message_received, received}, 5_000
    assert received.id == event2.id
  end
end
