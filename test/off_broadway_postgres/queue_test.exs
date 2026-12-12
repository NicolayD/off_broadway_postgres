defmodule OffBroadwayPostgres.QueueTest do
  # No database queries: the SQL is rendered with to_sql/3, which only needs
  # the repo process (started in test_helper.exs), not a connection.
  use ExUnit.Case, async: true

  import Ecto.Query, only: [dynamic: 2]

  alias Ecto.Adapters.SQL
  alias OffBroadwayPostgres.{Queue, TestRepo}
  alias OffBroadwayPostgres.TestSchemas.Event

  describe "new/1" do
    test "takes primary key, order and prefix from the schema by default" do
      q = queue()

      assert q.primary_key == :id
      assert q.order_by == :id
      assert q.prefix == nil
    end

    test "rejects fields the schema doesn't have" do
      assert_raise ArgumentError, ~r/has no field :created_on/, fn ->
        queue(order_by: :created_on)
      end

      assert_raise ArgumentError, ~r/has no field :status/, fn ->
        queue(on_success: {:update, set: [status: "done"]})
      end
    end

    test "requires pending when on_success sets several fields" do
      on_success = {:update, set: [type: "done", processed_at: :now]}

      assert_raise ArgumentError, ~r/:pending is required/, fn ->
        queue(on_success: on_success)
      end

      assert %Queue{} = queue(on_success: on_success, pending: dynamic([t], is_nil(t.type)))
    end

    test "delete mode has no pending condition" do
      assert queue(on_success: :delete).pending == nil
    end
  end

  describe "claim/2" do
    test "leases pending rows through a materialized CTE" do
      {sql, params} = to_sql(Queue.claim(queue(), 50))

      assert params == [300.0, 50]
      assert sql =~ ~s|WITH "subset" AS MATERIALIZED(|
      assert sql =~ ~s|se0."processed_at" IS NULL|
      assert sql =~ ~s|ORDER BY se0."id" LIMIT $2 FOR UPDATE SKIP LOCKED)|
      assert sql =~ ~s|SET "locked_at" = statement_timestamp() FROM "subset"|
      assert sql =~ ~s|RETURNING e0."id", e0."type"|
    end

    test "ANDs the filter with the other conditions" do
      {sql, _} = to_sql(Queue.claim(queue(filter: dynamic([t], t.type == "charge")), 10))

      assert sql =~ ~s|((se0."locked_at" IS NULL) OR (se0."locked_at" < statement_timestamp()|
      assert sql =~ ~s|AND (se0."type" = 'charge')|
    end

    test "applies the prefix to the tables but not to the CTE name" do
      {sql, _} = to_sql(Queue.claim(queue(prefix: "billing"), 10))

      assert sql =~ ~s|FROM "billing"."events" AS se0|
      assert sql =~ ~s|UPDATE "billing"."events" AS e0|
      assert sql =~ ~s|FROM "subset" AS f1|
    end

    test "delete mode only checks the lease" do
      {sql, _} = to_sql(Queue.claim(queue(on_success: :delete), 10))
      # RETURNING lists every field, so check only the subset's conditions.
      refute sql =~ ~s|se0."processed_at"|
    end
  end

  describe "ack_success/2 and ack_failure/2" do
    test "update sets values, :now and releases the lease" do
      q =
        queue(
          on_success: {:update, set: [type: "done", processed_at: :now]},
          pending: dynamic([t], is_nil(t.processed_at))
        )

      assert to_sql(Queue.ack_success(q, [1, 2])) ==
               {~s|UPDATE "events" AS e0 SET "type" = $1, "processed_at" = now(), | <>
                  ~s|"locked_at" = $2 WHERE (e0."id" = ANY($3))|, ["done", nil, [1, 2]]}
    end

    test "delete removes the rows" do
      assert to_sql(Queue.ack_success(queue(on_success: :delete), [1])) ==
               {~s|DELETE FROM "events" AS e0 WHERE (e0."id" = ANY($1))|, [[1]]}
    end

    test "expire is a noop" do
      assert Queue.ack_failure(queue(on_failure: :expire), [1]) == :noop
    end

    test "empty id lists are noops for every action" do
      assert Queue.ack_success(queue(), []) == :noop
      assert Queue.ack_success(queue(on_success: :delete), []) == :noop
      assert Queue.ack_failure(queue(on_failure: :delete), []) == :noop
    end
  end

  defp queue(opts \\ []), do: Queue.new(Keyword.merge([repo: TestRepo, schema: Event], opts))

  defp to_sql({op, query}), do: SQL.to_sql(op, TestRepo, query)
end
