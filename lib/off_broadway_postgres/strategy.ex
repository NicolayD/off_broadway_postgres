defmodule OffBroadwayPostgres.Strategy do
  @moduledoc """
  Behaviour for implementing custom PostgreSQL polling strategies.
  """

  @doc """
  Initialize the strategy state.
  """
  @callback init(state :: map()) :: map()

  @doc """
  Execute the strategy to fetch records.
  Returns updated state and fetched records.
  """
  @callback execute(state :: map()) :: {state :: map(), records :: list()}

  @doc """
  Called before executing the query.
  """
  @callback before_execute(state :: map()) :: map()

  @doc """
  Called after executing the query.
  """
  @callback after_execute(state :: map(), records :: list()) :: map()

  @doc """
  Handle PostgreSQL notifications (for notification strategy).
  """
  @callback handle_notification(state :: map(), channel :: String.t(), payload :: String.t()) ::
              {state :: map(), messages :: list()}

  @doc """
  Clean up resources on termination.
  """
  @callback terminate(state :: map()) :: :ok

  @optional_callbacks [before_execute: 1, after_execute: 2, handle_notification: 3, terminate: 1]
end
