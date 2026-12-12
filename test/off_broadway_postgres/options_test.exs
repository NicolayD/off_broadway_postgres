defmodule OffBroadwayPostgres.OptionsTest do
  use ExUnit.Case, async: true

  alias OffBroadwayPostgres.Options

  @required [repo: MyRepo, table: "events"]

  test "fills in defaults" do
    assert %{
             primary_key: :id,
             lease_column: :locked_at,
             on_success: {:update, set: [processed_at: {:fragment, "now()"}]},
             on_failure: :expire,
             batch_size: 100
           } = Map.new(validate())
  end

  test "requires repo and table" do
    assert_raise NimbleOptions.ValidationError, ~r/required :repo/, fn ->
      Options.validate!(table: "events")
    end

    assert_raise NimbleOptions.ValidationError, ~r/required :table/, fn ->
      Options.validate!(repo: MyRepo)
    end
  end

  test "accepts delete and update actions" do
    assert validate(on_success: :delete)[:on_success] == :delete
    assert validate(on_failure: :delete)[:on_failure] == :delete

    action = {:update, set: [status: "done"]}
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
      validate(on_success: {:update, set: [{"status", "done"}]})
    end
  end

  defp validate(opts \\ []), do: Options.validate!(Keyword.merge(@required, opts))
end
