defmodule FLAME.FLAMETest do
  use ExUnit.Case, async: true

  alias FLAME.Pool

  defp sim_long_running(pool, time \\ 1_000) do
    ref = make_ref()
    parent = self()

    task =
      Task.start_link(fn ->
        FLAME.call(pool, fn ->
          send(parent, {ref, :called})
          Process.sleep(time)
        end)
      end)

    receive do
      {^ref, :called} -> task
    end
  end

  setup config do
    case config do
      %{runner: runner_opts} ->
        runner_sup = Module.concat(config.test, "RunnerSup")
        pool_pid = start_supervised!({Pool, Keyword.merge(runner_opts, name: config.test)})

        {:ok, runner_sup: runner_sup, pool_pid: pool_pid}

      %{} ->
        :ok
    end
  end

  @tag runner: [min: 1, max: 2, max_concurrency: 2]
  test "init boots min runners synchronously and grows on demand",
       %{runner_sup: runner_sup} = config do
    min_pool = Supervisor.which_children(runner_sup)
    assert [{:undefined, _pid, :worker, [FLAME.Runner]}] = min_pool
    # execute against single runner
    assert FLAME.call(config.test, fn -> :works end) == :works

    # dynamically grows to max
    _task1 = sim_long_running(config.test)
    assert FLAME.call(config.test, fn -> :works end) == :works
    # max concurrency still below threshold
    assert Supervisor.which_children(runner_sup) == min_pool
    # max concurrency above threshold boots new runner
    _task2 = sim_long_running(config.test)
    assert FLAME.call(config.test, fn -> :works end) == :works
    new_pool = Supervisor.which_children(runner_sup)
    refute new_pool == min_pool
    assert length(new_pool) == 2
    # caller is now queued while waiting for available runner
    _task3 = sim_long_running(config.test)
    _task4 = sim_long_running(config.test)
    # task is queued and times out
    queued = spawn(fn -> FLAME.call(config.test, fn -> :queued end, timeout: 100) end)
    ref = Process.monitor(queued)
    assert_receive {:DOWN, ^ref, :process, _, {:timeout, _}}, 1000
    assert FLAME.call(config.test, fn -> :queued end) == :queued
    assert new_pool == Supervisor.which_children(runner_sup)
  end

  @tag runner: [min: 0, max: 1, max_concurrency: 2]
  test "concurrent calls on fully pending runners",
       %{runner_sup: runner_sup} = config do
    assert Supervisor.which_children(runner_sup) == []
    parent = self()

    Task.start_link(fn ->
      FLAME.call(config.test, fn ->
        send(parent, :called)
        Process.sleep(:infinity)
      end)
    end)

    Task.start_link(fn ->
      FLAME.call(config.test, fn ->
        send(parent, :called)
        Process.sleep(:infinity)
      end)
    end)

    assert_receive :called
    assert_receive :called
  end

  def on_grow_start(meta) do
    send(:failure_test, {:grow_start, meta})

    if Agent.get_and_update(:failure_test_counter, &{&1 + 1, &1 + 1}) <= 1 do
      raise "boom"
    end
  end

  def on_grow_end(result, meta) do
    send(:failure_test, {:grow_start_end, result, meta})
  end

  @tag runner: [
         min: 1,
         max: 2,
         max_concurrency: 1,
         on_grow_start: &__MODULE__.on_grow_start/1,
         on_grow_end: &__MODULE__.on_grow_end/2
       ]
  test "failure of pending async runner bootup", %{runner_sup: runner_sup} = config do
    parent = self()

    ExUnit.CaptureLog.capture_log(fn ->
      start_supervised!(
        {Agent,
         fn ->
           Process.register(self(), :failure_test_counter)
           0
         end}
      )

      Process.register(self(), :failure_test)
      assert [{:undefined, _pid, :worker, [FLAME.Runner]}] = Supervisor.which_children(runner_sup)
      # max concurrency above threshold tries to boot new runner
      _task2 = sim_long_running(config.test, :infinity)

      spawn_link(fn ->
        FLAME.cast(config.test, fn -> send(parent, :fullfilled) end)
        Process.sleep(:infinity)
      end)

      # first attempt fails
      refute_receive :fullfilled
      assert_receive {:grow_start, %{count: 2, pid: pid}}
      assert_receive {:grow_start_end, {:exit, _}, %{pid: ^pid, count: 1}}
      assert length(Supervisor.which_children(runner_sup)) == 1

      # retry attempt succeeds
      assert_receive {:grow_start, %{count: 2, pid: pid}}, 1000
      assert_receive {:grow_start_end, :ok, %{pid: ^pid, count: 2}}
      # queued og caller is now fullfilled from retried runner boot
      assert_receive :fullfilled
      assert FLAME.call(config.test, fn -> :works end) == :works
      assert length(Supervisor.which_children(runner_sup)) == 2
    end)
  end

  @tag runner: [min: 1, max: 2, max_concurrency: 2, idle_shutdown_after: 500]
  test "idle shutdown", %{runner_sup: runner_sup} = config do
    sim_long_running(config.test, 100)
    sim_long_running(config.test, 100)
    sim_long_running(config.test, 100)

    # we've scaled from min 1 to max 2 at this point
    assert [
             {:undefined, runner1, :worker, [FLAME.Runner]},
             {:undefined, runner2, :worker, [FLAME.Runner]}
           ] = Supervisor.which_children(runner_sup)

    Process.monitor(runner1)
    Process.monitor(runner2)
    assert_receive {:DOWN, _ref, :process, ^runner2, {:shutdown, :idle}}, 1000
    refute_receive {:DOWN, _ref, :process, ^runner1, {:shutdown, :idle}}

    assert [{:undefined, ^runner1, :worker, [FLAME.Runner]}] =
             Supervisor.which_children(runner_sup)
  end

  @tag runner: [min: 1, max: 1, max_concurrency: 2, idle_shutdown_after: 500]
  test "pool runner DOWN exits any active checkouts", %{runner_sup: runner_sup} = config do
    {:ok, active_checkout} = sim_long_running(config.test, 10_000)
    Process.unlink(active_checkout)
    Process.monitor(active_checkout)
    assert [{:undefined, runner, :worker, [FLAME.Runner]}] = Supervisor.which_children(runner_sup)
    Process.exit(runner, :brutal_kill)
    assert_receive {:DOWN, _ref, :process, ^active_checkout, :killed}
  end

  @tag runner: [min: 0, max: 1, max_concurrency: 2, idle_shutdown_after: 50]
  test "call links", %{runner_sup: runner_sup} = config do
    ExUnit.CaptureLog.capture_log(fn ->
      parent = self()
      # links by defaults
      Process.flag(:trap_exit, true)

      caught =
        try do
          FLAME.call(
            config.test,
            fn ->
              send(parent, {:called, self()})
              Process.exit(self(), :kill)
            end
          )
        catch
          kind, reason -> {kind, reason}
        end

      [{:undefined, runner, :worker, [FLAME.Runner]}] = Supervisor.which_children(runner_sup)
      Process.monitor(runner)
      assert {:exit, :killed} = caught
      assert_receive {:called, _flame_pid}
      assert_receive {:DOWN, _ref, :process, ^runner, {:shutdown, :idle}}

      # link: false
      Process.flag(:trap_exit, false)
      assert Supervisor.which_children(runner_sup) == []
      parent = self()

      caught =
        try do
          FLAME.call(
            config.test,
            fn ->
              send(parent, {:called, self()})
              raise "boom"
            end,
            link: false
          )
        catch
          kind, reason -> {kind, reason}
        end

      [{:undefined, runner_pid, :worker, [FLAME.Runner]}] = Supervisor.which_children(runner_sup)
      Process.monitor(runner_pid)
      assert {:exit, {%RuntimeError{message: "boom"}, _}} = caught
      assert_receive {:called, flame_pid}
      Process.monitor(flame_pid)
      assert_receive {:DOWN, _ref, :process, ^flame_pid, :noproc}
      assert_receive {:DOWN, _ref, :process, ^runner_pid, {:shutdown, :idle}}
      assert Supervisor.which_children(runner_sup) == []
    end)
  end

  @tag runner: [min: 0, max: 1, max_concurrency: 2, idle_shutdown_after: 50]
  test "cast with link false", %{runner_sup: runner_sup} = config do
    ExUnit.CaptureLog.capture_log(fn ->
      assert Supervisor.which_children(runner_sup) == []
      parent = self()

      FLAME.cast(
        config.test,
        fn ->
          send(parent, {:called, self()})
          raise "boom"
        end,
        link: false
      )

      assert_receive {:called, flame_pid}
      Process.monitor(flame_pid)
      [{:undefined, runner_pid, :worker, [FLAME.Runner]}] = Supervisor.which_children(runner_sup)
      assert_receive {:DOWN, _ref, :process, ^flame_pid, :noproc}
      Process.monitor(runner_pid)
      assert_receive {:DOWN, _ref, :process, ^runner_pid, {:shutdown, :idle}}
      assert Supervisor.which_children(runner_sup) == []
    end)
  end

  describe "cast" do
    @tag runner: [min: 1, max: 2, max_concurrency: 2, idle_shutdown_after: 500]
    test "normal execution", %{} = config do
      sim_long_running(config.test, 100)
      parent = self()

      assert FLAME.cast(config.test, fn ->
               send(parent, {:ran, self()})

               receive do
                 :continue -> :ok
               end
             end) == :ok

      assert_receive {:ran, cast_pid}
      Process.monitor(cast_pid)
      send(cast_pid, :continue)
      assert_receive {:DOWN, _ref, :process, ^cast_pid, :normal}
    end

    def growth_grow_start(meta) do
      send(Process.whereis(:current_test), {:grow_start, meta})
    end

    @tag runner: [
           min: 0,
           max: 2,
           max_concurrency: 1,
           on_grow_start: &__MODULE__.growth_grow_start/1
         ]
    test "pool growth", %{} = config do
      Process.register(self(), :current_test)
      parent = self()

      for i <- [1, 2, 3] do
        assert FLAME.cast(config.test, fn ->
                 send(parent, {:ran, i, self()})
                 Process.sleep(500)
               end) == :ok
      end

      for i <- [1, 2, 3] do
        assert_receive {:ran, ^i, cast_pid}
        Process.monitor(cast_pid)
        assert_receive {:DOWN, _ref, :process, ^cast_pid, _}, 1000
      end

      assert_receive {:grow_start, %{count: 1}}, 1000
      assert_receive {:grow_start, %{count: 2}}, 1000
      refute_receive {:grow_start, _}, 1000
    end

    @tag runner: [min: 1, max: 2, max_concurrency: 2, idle_shutdown_after: 500]
    test "with exit and default link", %{} = config do
      ExUnit.CaptureLog.capture_log(fn ->
        Process.flag(:trap_exit, true)
        sim_long_running(config.test, 100)
        parent = self()

        assert FLAME.cast(config.test, fn ->
                 send(parent, {:ran, self()})

                 receive do
                   :continue -> exit(:boom)
                 end
               end) == :ok

        assert_receive {:ran, cast_pid}
        Process.monitor(cast_pid)
        send(cast_pid, :continue)
        assert_receive {:EXIT, ^cast_pid, :boom}
      end)
    end
  end

  describe "process placement" do
    @tag runner: [min: 0, max: 2, max_concurrency: 2, idle_shutdown_after: 100]
    test "place_child/2", %{runner_sup: runner_sup} = config do
      assert [] = Supervisor.which_children(runner_sup)
      assert {:ok, pid} = FLAME.place_child(config.test, {Agent, fn -> 1 end})
      Process.monitor(pid)

      assert [{:undefined, runner, :worker, [FLAME.Runner]}] =
               Supervisor.which_children(runner_sup)

      Process.monitor(runner)
      assert Agent.get(pid, & &1) == 1
      # does not idle down runner or actively placed children
      refute_receive {:DOWN, _ref, :process, _, _}, 1000
      # active caller to prevent idle down
      assert FLAME.cast(config.test, fn ->
               Process.sleep(1_000)
             end) == :ok

      Agent.stop(pid)
      assert_receive {:DOWN, _ref, :process, ^pid, _}, 100

      # runner does not idle down with active checkout from cast
      refute_receive {:DOWN, _ref, :process, ^runner, _}, 1000

      # runner idles down now that placed child and cast callers are gone
      assert_receive {:DOWN, _ref, :process, ^runner, _}, 1000
    end

    @tag runner: [min: 0, max: 2, max_concurrency: 2, idle_shutdown_after: 100]
    test "place_child links", %{runner_sup: runner_sup} = config do
      # links by default
      Process.flag(:trap_exit, true)
      assert {:ok, pid} = FLAME.place_child(config.test, {Agent, fn -> 1 end})

      assert [{:undefined, runner, :worker, [FLAME.Runner]}] =
               Supervisor.which_children(runner_sup)

      Process.monitor(runner)

      Process.exit(pid, :kill)
      assert_receive {:EXIT, ^pid, :killed}, 100

      # runner idles down now that placed child and cast callers are gone
      assert_receive {:DOWN, _ref, :process, ^runner, _}, 1000

      # with explicit link: false
      Process.flag(:trap_exit, false)
      assert {:ok, pid} = FLAME.place_child(config.test, {Agent, fn -> 1 end}, link: false)
      Process.monitor(pid)

      assert [{:undefined, runner, :worker, [FLAME.Runner]}] =
               Supervisor.which_children(runner_sup)

      Process.monitor(runner)

      Process.exit(pid, :kill)
      assert_receive {:DOWN, _ref, :process, ^pid, :killed}, 100

      # runner idles down now that placed child and cast callers are gone
      assert_receive {:DOWN, _ref, :process, ^runner, _}, 1000
    end

    @tag runner: [min: 0, max: 2, max_concurrency: 2, idle_shutdown_after: 100]
    test "place_child when caller exits", %{runner_sup: runner_sup} = config do
      # links by default
      parent = self()

      caller =
        spawn(fn ->
          {:ok, pid} = FLAME.place_child(config.test, {Agent, fn -> 1 end})
          send(parent, {:child, pid})
          Process.sleep(:infinity)
        end)

      assert_receive {:child, placed_child}

      assert [{:undefined, runner, :worker, [FLAME.Runner]}] =
               Supervisor.which_children(runner_sup)

      Process.monitor(runner)
      Process.monitor(placed_child)

      Process.exit(caller, :kill)

      assert_receive {:DOWN, _ref, :process, ^placed_child, _}
      # runner idles down now that placed child and cast callers are gone
      assert_receive {:DOWN, _ref, :process, ^runner, _}, 1000

      # with link: false
      caller =
        spawn(fn ->
          {:ok, pid} = FLAME.place_child(config.test, {Agent, fn -> 1 end}, link: false)
          send(parent, {:child, pid})
          Process.sleep(:infinity)
        end)

      assert_receive {:child, placed_child}

      assert [{:undefined, runner, :worker, [FLAME.Runner]}] =
               Supervisor.which_children(runner_sup)

      Process.monitor(runner)
      Process.monitor(placed_child)
      Process.exit(caller, :kill)

      refute_receive {:DOWN, _ref, :process, ^placed_child, _}
      # runner does not idle down when caller goes away since placed child still running
      refute_receive {:DOWN, _ref, :process, ^runner, _}, 1000

      Process.exit(placed_child, :kill)
      assert_receive {:DOWN, _ref, :process, ^placed_child, _}
      # runner idles down now that placed child and cast callers are gone
      assert_receive {:DOWN, _ref, :process, ^runner, _}, 1000
    end
  end

  describe "resource tracking" do
    @tag runner: [min: 0, max: 1]
    test "local", config do
      name = :"#{config.test}_trackable"
      ref = make_ref()
      trackable = %MyTrackable{name: name, ref: ref}
      non_trackable = URI.new!("/")

      {[{map}], [pid]} =
        FLAME.track_resources([{%{"yes" => trackable, "no" => non_trackable}}], [], node())

      assert map_size(map) == 2
      assert ^non_trackable = map["no"]
      assert %MyTrackable{name: ^name, ref: ^ref, pid: ^pid} = map["yes"]
      assert Process.whereis(name) == pid

      monitor_ref = Process.monitor(pid)
      send(pid, {ref, :stop})
      assert_receive {:DOWN, ^monitor_ref, _, _, :normal}
    end

    @tag runner: [min: 0, max: 2, max_concurrency: 2, idle_shutdown_after: 100]
    test "remote without tracking", config do
      name = :"#{config.test}_trackable"
      non_trackable = URI.new!("/")

      [{map}] =
        FLAME.call(config.test, fn ->
          ref = make_ref()
          trackable = %MyTrackable{name: name, ref: ref}
          [{%{"yes" => trackable, "no" => non_trackable}}]
        end)

      assert map_size(map) == 2
      assert ^non_trackable = map["no"]
      assert %MyTrackable{pid: nil} = map["yes"]
    end

    @tag runner: [min: 0, max: 2, max_concurrency: 2, idle_shutdown_after: 100]
    test "remote with tracking", %{runner_sup: runner_sup} = config do
      name = :"#{config.test}_trackable"
      non_trackable = URI.new!("/")

      [{map}] =
        FLAME.call(
          config.test,
          fn ->
            ref = make_ref()
            trackable = %MyTrackable{name: name, ref: ref}
            [{%{"yes" => trackable, "no" => non_trackable}}]
          end,
          track_resources: true
        )

      assert [{:undefined, runner, :worker, [FLAME.Runner]}] =
               Supervisor.which_children(runner_sup)

      Process.monitor(runner)
      assert map_size(map) == 2
      assert ^non_trackable = map["no"]
      assert %MyTrackable{pid: pid} = trackable = map["yes"]
      assert Process.alive?(pid)
      refute_receive {:DOWN, _, _, ^runner, _}, 1000
      send(pid, {trackable.ref, :stop})
      assert_receive {:DOWN, _, _, ^runner, {:shutdown, :idle}}, 1000
    end

    @tag runner: [
           min: 0,
           max: 2,
           max_concurrency: 2,
           idle_shutdown_after: 100,
           track_resources: true
         ]
    test "remote with tracking enabled at pool level", %{runner_sup: runner_sup} = config do
      name = :"#{config.test}_trackable"
      non_trackable = URI.new!("/")

      [{map}] =
        FLAME.call(
          config.test,
          fn ->
            ref = make_ref()
            trackable = %MyTrackable{name: name, ref: ref}
            [{%{"yes" => trackable, "no" => non_trackable}}]
          end
        )

      assert [{:undefined, runner, :worker, [FLAME.Runner]}] =
               Supervisor.which_children(runner_sup)

      Process.monitor(runner)
      assert map_size(map) == 2
      assert ^non_trackable = map["no"]
      assert %MyTrackable{pid: pid} = trackable = map["yes"]
      assert Process.alive?(pid)
      refute_receive {:DOWN, _, _, ^runner, _}, 1000
      send(pid, {trackable.ref, :stop})
      assert_receive {:DOWN, _, _, ^runner, {:shutdown, :idle}}, 1000
    end

    @tag runner: [
           min: 0,
           max: 1,
           max_concurrency: 1,
           idle_shutdown_after: 100,
           track_resources: true
         ]
    test "remote with tracking max concurrency", %{runner_sup: runner_sup} = config do
      non_trackable = URI.new!("/")

      call = fn count ->
        ref = make_ref()

        trackables =
          for _ <- 1..count,
              do: %MyTrackable{
                name: :"#{config.test}_trackable_#{System.unique_integer()}",
                ref: ref
              }

        [{%{"yes" => trackables, "no" => non_trackable}}]
      end

      [{map}] = FLAME.call(config.test, fn -> call.(2) end)

      assert [{:undefined, runner, :worker, [FLAME.Runner]}] =
               Supervisor.which_children(runner_sup)

      Process.monitor(runner)
      assert map_size(map) == 2
      assert ^non_trackable = map["no"]
      assert [%MyTrackable{} = trackable1, %MyTrackable{} = trackable2] = map["yes"]

      # original trackables still occupies the slots
      assert Process.alive?(trackable1.pid)
      assert Process.alive?(trackable2.pid)
      refute_receive {:DOWN, _, _, ^runner, _}, 1000

      # check in the trackable 1
      send(trackable1.pid, {trackable1.ref, :stop})

      # no idle down because second trackable still alive
      refute_receive {:DOWN, _, _, ^runner, _}, 1000

      # trackable2 occupies the only available slot, so next call times out
      caught =
        try do
          FLAME.call(config.test, fn -> call.(1) end, timeout: 1000)
        catch
          kind, reason -> {kind, reason}
        end

      assert {:exit, {:timeout, _}} = caught

      # check in the trackable 2
      send(trackable2.pid, {trackable2.ref, :stop})

      # runner is now free for more work on open slot
      [{map}] = FLAME.call(config.test, fn -> call.(1) end)

      assert [{:undefined, runner, :worker, [FLAME.Runner]}] =
               Supervisor.which_children(runner_sup)

      Process.monitor(runner)
      assert map_size(map) == 2
      assert ^non_trackable = map["no"]
      assert [%MyTrackable{pid: pid} = trackable] = map["yes"]

      # check in the trackable
      send(pid, {trackable.ref, :stop})

      # runner idles down
      assert_receive {:DOWN, _, _, ^runner, {:shutdown, :idle}}, 1000
    end
  end

  test "code_sync artifact cleaner", config do
    mock = FLAME.Test.CodeSyncMock.new()

    cleaner = Module.concat(config.test, "Cleaner")

    pool_pid =
      start_supervised!(
        {Pool, min: 1, max: 1, max_concurrency: 1, name: config.test, code_sync: mock.opts}
      )

    assert [artifact] = FLAME.Pool.Cleaner.list_paths(cleaner)
    assert File.exists?(artifact)
    assert FLAME.call(config.test, fn -> :works end) == :works
    Supervisor.stop(pool_pid)
    refute File.exists?(artifact)
  end

  describe "always-on runners" do
    defp start_pool(config, opts) do
      start_supervised!({Pool, Keyword.merge(opts, name: config.test)})
      Process.whereis(config.test)
    end

    defp pool_runner_pids(pool_pid) do
      pool_pid
      |> :sys.get_state()
      |> Map.fetch!(:runners)
      |> Enum.map(fn {_, r} -> r.pid end)
      |> Enum.filter(&Process.alive?/1)
    end

    defp min_runner_pids(pool_pid) do
      pool_pid
      |> :sys.get_state()
      |> Map.fetch!(:runners)
      |> Enum.filter(fn {_, r} -> r.min end)
      |> Enum.map(fn {_, r} -> r.pid end)
    end

    defp pool_total_count(pool_pid) do
      state = :sys.get_state(pool_pid)
      map_size(state.runners) + map_size(state.pending_runners)
    end

    defp await_runners(pool_pid, count, timeout \\ 1_000) do
      deadline = System.monotonic_time(:millisecond) + timeout
      do_await_runners(pool_pid, count, deadline)
    end

    defp do_await_runners(pool_pid, count, deadline) do
      pids = pool_runner_pids(pool_pid)

      cond do
        length(pids) == count ->
          pids

        System.monotonic_time(:millisecond) > deadline ->
          flunk("expected #{count} runners, got #{length(pids)}")

        true ->
          Process.sleep(10)
          do_await_runners(pool_pid, count, deadline)
      end
    end

    defp kill_runner(pid) do
      ref = Process.monitor(pid)
      Process.exit(pid, :kill)
      assert_receive {:DOWN, ^ref, :process, ^pid, :killed}
    end

    # a call that holds its runner busy, and is not linked to the test
    defp busy_call(pool, time) do
      parent = self()
      ref = make_ref()

      pid =
        spawn(fn ->
          FLAME.call(pool, fn ->
            send(parent, {ref, :called})
            Process.sleep(time)
          end)
        end)

      assert_receive {^ref, :called}, 2_000
      pid
    end

    # on_grow_start hook: reports each async boot, holds the first `:hold` boots until they get
    # `:release`, fails the first `:fail` boots
    defp boot_hook(parent, opts \\ []) do
      fail = Keyword.get(opts, :fail, 0)
      delay = Keyword.get(opts, :delay, 0)
      hold = Keyword.get(opts, :hold, 0)
      {:ok, counter} = Agent.start_link(fn -> 0 end)

      fn meta ->
        send(parent, {:boot, System.monotonic_time(:millisecond), meta})
        attempt = Agent.get_and_update(counter, &{&1 + 1, &1 + 1})
        if delay > 0, do: Process.sleep(delay)

        if attempt <= hold do
          send(parent, {:held, self()})

          receive do
            :release -> :ok
          end
        end

        if attempt <= fail, do: raise("boom")
      end
    end

    test "a lost always-on runner is replaced at once", config do
      pool = start_pool(config, min: 2, max: 3, max_concurrency: 1, idle_shutdown_after: 200)
      [a, b] = pool_runner_pids(pool)
      kill_runner(a)

      pids = await_runners(pool, 2)
      assert b in pids
      refute a in pids
    end

    test "a replacement stays on when the pool is idle", config do
      pool = start_pool(config, min: 2, max: 3, max_concurrency: 1, idle_shutdown_after: 200)
      [a, _b] = pool_runner_pids(pool)
      kill_runner(a)
      pids = Enum.sort(await_runners(pool, 2))

      Process.sleep(700)
      assert Enum.sort(pool_runner_pids(pool)) == pids
      assert length(min_runner_pids(pool)) == 2
    end

    test "two always-on runners lost together are both replaced", config do
      pool = start_pool(config, min: 2, max: 3, max_concurrency: 1, idle_shutdown_after: 200)
      [a, b] = pool_runner_pids(pool)
      Process.exit(a, :kill)
      Process.exit(b, :kill)

      pids = await_runners(pool, 2)
      assert Enum.all?(pids, &(&1 not in [a, b]))
      Process.sleep(500)
      assert Enum.sort(pool_runner_pids(pool)) == Enum.sort(pids)
    end

    test "an always-on runner lost while extra runners are busy is replaced at once", config do
      pool = start_pool(config, min: 2, max: 4, max_concurrency: 1, idle_shutdown_after: 300)
      busy_call(config.test, 2_000)
      busy_call(config.test, 2_000)
      busy_call(config.test, 2_000)
      assert [_, _, _] = pool_runner_pids(pool)

      [a, _] = min_runner_pids(pool)
      kill_runner(a)

      # the extra runner is still busy: the replacement does not wait for it to idle out
      assert a not in await_runners(pool, 3, 1_000)

      # calls end, the extra runner idles out, the always-on pair stays
      [_, _] = pids = await_runners(pool, 2, 4_000)
      Process.sleep(700)
      assert Enum.sort(pool_runner_pids(pool)) == Enum.sort(pids)
      assert length(min_runner_pids(pool)) == 2
    end

    test "a lost replacement is replaced too", config do
      pool = start_pool(config, min: 1, max: 2, max_concurrency: 1, idle_shutdown_after: 200)
      [a] = pool_runner_pids(pool)
      kill_runner(a)
      [b] = await_runners(pool, 1)
      refute b == a

      kill_runner(b)
      [c] = await_runners(pool, 1)
      refute c in [a, b]

      Process.sleep(600)
      assert pool_runner_pids(pool) == [c]
    end

    test "calls waiting for a lost runner run on its replacement", config do
      pool = start_pool(config, min: 1, max: 1, max_concurrency: 1)
      busy = busy_call(config.test, 10_000)
      assert busy

      tasks =
        for i <- 1..2 do
          Task.async(fn -> FLAME.call(config.test, fn -> {:ran, i} end, timeout: 3_000) end)
        end

      wait_until(fn -> FLAME.Queue.size(:sys.get_state(pool).waiting) == 2 end)
      [a] = pool_runner_pids(pool)
      kill_runner(a)

      assert tasks |> Enum.map(&Task.await(&1, 3_000)) |> Enum.sort() == [ran: 1, ran: 2]
    end

    test "replacing a lost runner never takes the pool above max", config do
      hook = boot_hook(self(), delay: 300)

      pool =
        start_pool(config,
          min: 2,
          max: 3,
          max_concurrency: 1,
          idle_shutdown_after: 300,
          on_grow_start: hook
        )

      busy_call(config.test, 1_500)
      busy_call(config.test, 1_500)
      busy_call(config.test, 1_500)
      assert_receive {:boot, _, _}
      assert pool_total_count(pool) == 3

      [a, _] = min_runner_pids(pool)
      kill_runner(a)

      # more calls arrive while the replacement boots
      callers =
        for _ <- 1..3 do
          Task.async(fn -> FLAME.call(config.test, fn -> :ok end, timeout: 5_000) end)
        end

      deadline = System.monotonic_time(:millisecond) + 1_000

      Stream.repeatedly(fn ->
        assert pool_total_count(pool) <= 3
        Process.sleep(10)
      end)
      |> Enum.take_while(fn _ -> System.monotonic_time(:millisecond) < deadline end)

      assert Enum.map(callers, &Task.await(&1, 5_000)) == [:ok, :ok, :ok]
      assert length(min_runner_pids(pool)) == 2
    end

    @tag :capture_log
    test "a failed replacement boot is retried after one second", config do
      hook = boot_hook(self(), fail: 1)
      pool = start_pool(config, min: 1, max: 2, max_concurrency: 1, on_grow_start: hook)
      [a] = pool_runner_pids(pool)
      kill_runner(a)

      assert_receive {:boot, t1, %{count: 1}}, 500
      assert_receive {:boot, t2, %{count: 1}}, 2_500
      assert t2 - t1 >= 800

      [b] = await_runners(pool, 1)
      assert b != a
    end

    @tag :capture_log
    test "a replacement boot that fails repeatedly is retried until it boots", config do
      hook = boot_hook(self(), fail: 3)

      pool =
        start_pool(config,
          min: 1,
          max: 2,
          max_concurrency: 1,
          idle_shutdown_after: 200,
          on_grow_start: hook
        )

      [a] = pool_runner_pids(pool)
      kill_runner(a)

      times =
        for _ <- 1..4 do
          assert_receive {:boot, t, _}, 2_500
          t
        end

      assert times |> Enum.chunk_every(2, 1, :discard) |> Enum.all?(fn [x, y] -> y - x >= 800 end)
      [b] = await_runners(pool, 1)
      Process.sleep(600)
      assert pool_runner_pids(pool) == [b]
      refute_received {:boot, _, _}
    end

    @tag :capture_log
    test "failed boots of a replacement and of an extra runner are both retried", config do
      hook = boot_hook(self(), fail: 2, hold: 2)

      pool =
        start_pool(config,
          min: 1,
          max: 2,
          max_concurrency: 1,
          idle_shutdown_after: 300,
          on_grow_start: hook
        )

      [a] = pool_runner_pids(pool)
      kill_runner(a)
      # two calls wait: one boot is for the replacement, one for an extra runner
      callers =
        for _ <- 1..2 do
          Task.async(fn -> FLAME.call(config.test, fn -> :ok end, timeout: 10_000) end)
        end

      # both boots are under way together, then both fail
      assert_receive {:held, p1}, 1_000
      assert_receive {:held, p2}, 1_000
      assert p1 != p2
      assert_receive {:boot, _, _}
      assert_receive {:boot, _, _}
      failed_at = System.monotonic_time(:millisecond)
      send(p1, :release)
      send(p2, :release)

      # both are tried again, after the pause
      for _ <- 1..2 do
        assert_receive {:boot, t, _}, 2_500
        assert t - failed_at >= 800
      end

      assert Enum.map(callers, &Task.await(&1, 10_000)) == [:ok, :ok]

      # the extra runner idles out, the always-on runner stays
      wait_until(fn -> length(min_runner_pids(pool)) == 1 end)
      [b] = min_runner_pids(pool)
      Process.sleep(900)
      assert pool_runner_pids(pool) == [b]
    end

    @tag :capture_log
    test "a lost always-on runner is replaced at once while an extra boot waits to retry",
         config do
      hook = boot_hook(self(), fail: 1)

      pool =
        start_pool(config,
          min: 1,
          max: 2,
          max_concurrency: 1,
          idle_shutdown_after: 300,
          on_grow_start: hook
        )

      [a] = pool_runner_pids(pool)
      busy_call(config.test, 5_000)
      caller = Task.async(fn -> FLAME.call(config.test, fn -> :ok end, timeout: 10_000) end)

      # the extra boot fails and waits for the retry timer
      assert_receive {:boot, _, %{count: 2}}, 1_000
      wait_until(fn -> :sys.get_state(pool).async_boot_timer != nil end)

      kill_runner(a)
      killed_at = System.monotonic_time(:millisecond)

      assert_receive {:boot, t, _}, 1_000
      assert t - killed_at < 500
      assert Task.await(caller, 10_000) == :ok
    end

    @tag :capture_log
    test "a failed extra boot is not retried when its caller gave up", config do
      hook = boot_hook(self(), fail: 1)

      pool =
        start_pool(config,
          min: 1,
          max: 2,
          max_concurrency: 1,
          idle_shutdown_after: 200,
          on_grow_start: hook
        )

      busy_call(config.test, 5_000)

      gave_up = spawn(fn -> FLAME.call(config.test, fn -> :ok end, timeout: 300) end)
      ref = Process.monitor(gave_up)
      assert_receive {:boot, _, %{count: 2}}, 500
      assert_receive {:DOWN, ^ref, :process, _, {:timeout, _}}, 1_000

      refute_receive {:boot, _, _}, 1_500
      assert length(pool_runner_pids(pool)) == 1
    end

    test "an extra runner that idles out is not replaced", config do
      hook = boot_hook(self())

      pool =
        start_pool(config,
          min: 1,
          max: 2,
          max_concurrency: 1,
          idle_shutdown_after: 200,
          on_grow_start: hook
        )

      [a] = pool_runner_pids(pool)

      busy_call(config.test, 200)
      busy_call(config.test, 200)
      assert_receive {:boot, _, _}
      assert length(pool_runner_pids(pool)) == 2

      assert [^a] = await_runners(pool, 1, 2_000)
      Process.sleep(1_500)
      assert pool_runner_pids(pool) == [a]
      refute_received {:boot, _, _}
    end

    defp wait_until(fun, timeout \\ 1_000) do
      deadline = System.monotonic_time(:millisecond) + timeout

      Stream.repeatedly(fn -> fun.() || (Process.sleep(10) && false) end)
      |> Enum.find(fn ok -> ok || System.monotonic_time(:millisecond) > deadline end)
      |> then(fn ok -> assert ok, "condition not met in #{timeout}ms" end)
    end
  end
end
