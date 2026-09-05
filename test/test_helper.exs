{:ok, _} = OffBroadwayPostgres.TestRepo.start_link()
Ecto.Adapters.SQL.Sandbox.mode(OffBroadwayPostgres.TestRepo, :manual)

ExUnit.start()
