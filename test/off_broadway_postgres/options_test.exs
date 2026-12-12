defmodule OffBroadwayPostgres.OptionsTest do
  use ExUnit.Case, async: true

  import Ecto.Query, only: [dynamic: 2]

  alias OffBroadwayPostgres.Options
  alias OffBroadwayPostgres.TestSchemas.Event

  @required [repo: MyRepo, schema: Event]

  test "fills in defaults" do
    assert %{
             primary_key: nil,
             order_by: nil,
             lease_column: :locked_at,
             on_success: {:update, set: [processed_at: :now]},
             on_failure: :expire,
             batch_size: 100
           } = Map.new(validate())
  end

  test "requires repo and schema" do
    assert_raise NimbleOptions.ValidationError, ~r/required :repo/, fn ->
      Options.validate!(schema: Event)
    end

    assert_raise NimbleOptions.ValidationError, ~r/required :schema/, fn ->
      Options.validate!(repo: MyRepo)
    end
  end

  test "rejects modules that aren't Ecto schemas" do
    assert_raise NimbleOptions.ValidationError, ~r/expected :schema to be an Ecto schema/, fn ->
      validate(schema: String)
    end
  end

  test "accepts dynamic expressions for pending and filter" do
    pending = dynamic([t], is_nil(t.processed_at))
    assert validate(pending: pending)[:pending] == pending

    assert_raise NimbleOptions.ValidationError, fn ->
      validate(filter: "type = 'charge'")
    end
  end

  test "accepts delete and update actions" do
    assert validate(on_success: :delete)[:on_success] == :delete
    assert validate(on_failure: :delete)[:on_failure] == :delete

    action = {:update, set: [type: "done"]}
    assert validate(on_success: action)[:on_success] == action
  end

  test ":expire is only valid for on_failure" do
    assert_raise NimbleOptions.ValidationError, ~r/invalid on_success action: :expire/, fn ->
      validate(on_success: :expire)
    end
  end

  test "rejects empty or malformed set lists" do
    assert_raise NimbleOptions.ValidationError, ~r/non-empty keyword list/, fn ->
      validate(on_success: {:update, set: []})
    end

    assert_raise NimbleOptions.ValidationError, ~r/non-empty keyword list/, fn ->
      validate(on_success: {:update, set: [{"type", "done"}]})
    end
  end

  defp validate(opts \\ []), do: Options.validate!(Keyword.merge(@required, opts))
end
