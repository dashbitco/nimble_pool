defmodule NimblePoolTest do
  use ExUnit.Case

  defmodule StatelessPool do
    @behaviour NimblePool

    def init_pool([{:init_pool, fun} | rest]), do: fun.(rest)
    def init_pool(rest), do: {:ok, rest}

    def init_worker([{:init_worker, fun} | rest] = pool_state) do
      tuple = fun.(rest)
      Tuple.insert_at(tuple, tuple_size(tuple), pool_state)
    end

    def handle_checkout(command, from, instructions, pool_state) do
      next(instructions, :handle_checkout, &[command, from, &1, pool_state])
    end

    def handle_checkin(client_state, from, instructions, pool_state) do
      next(instructions, :handle_checkin, &[client_state, from, &1, pool_state])
    end

    def handle_info(message, instructions) do
      next(instructions, :handle_info, &[message, &1])
    end

    def handle_ping(instructions, pool_state) do
      next(instructions, :handle_ping, &[&1, pool_state])
    end

    def terminate_worker(reason, instructions, pool_state) do
      # We always allow skip ahead on terminate
      instructions = Enum.drop_while(instructions, &(elem(&1, 0) != :terminate_worker))
      next(instructions, :terminate_worker, &[reason, &1, pool_state])
    end

    defp next([{instruction, return} | instructions], instruction, args) do
      apply(return, args.(instructions))
    end

    defp next(instructions, instruction, _args) do
      raise "expected #{inspect(instruction)}, state was #{inspect(instructions)}"
    end
  end

  defmodule TestAgent do
    use Agent

    def start_link(instructions) do
      Agent.start_link(fn -> instructions end)
    end

    def next(pid, instruction, args) do
      return =
        Agent.get_and_update(pid, fn
          [{^instruction, return} | instructions] when is_function(return) ->
            {return, instructions}

          # Always accept terminate_pool as a valid instruction when there is no more instructions
          [] = state ->
            if instruction == :terminate_pool,
              do: {fn _, _ -> :ok end, []},
              else: raise("expected #{inspect(instruction)}, state was #{inspect(state)}")

          state ->
            raise "expected #{inspect(instruction)}, state was #{inspect(state)}"
        end)

      apply(return, args)
    end

    def instructions(pid) do
      Agent.get(pid, & &1)
    end
  end

  defmodule StatefulPool do
    @behaviour NimblePool

    def init_worker(pid) do
      TestAgent.next(pid, :init_worker, [pid])
    end

    def handle_checkout(command, from, worker_state, pool_state) do
      TestAgent.next(pool_state, :handle_checkout, [command, from, worker_state, pool_state])
    end

    def handle_checkin(client_state, from, worker_state, pool_state) do
      TestAgent.next(pool_state, :handle_checkin, [client_state, from, worker_state, pool_state])
    end

    def handle_update(command, worker_state, pool_state) do
      TestAgent.next(pool_state, :handle_update, [command, worker_state, pool_state])
    end

    def handle_info(message, worker_state) do
      TestAgent.next(worker_state, :handle_info, [message, worker_state])
    end

    def handle_ping(worker_state, pool_state) do
      TestAgent.next(pool_state, :handle_ping, [worker_state, pool_state])
    end

    def terminate_worker(reason, worker_state, pid) do
      TestAgent.next(pid, :terminate_worker, [reason, worker_state, pid])
    end

    def terminate_pool(reason, pool_state) do
      TestAgent.next(pool_state.state, :terminate_pool, [reason, pool_state])
    end

    def handle_cancelled(context, pool_state) do
      TestAgent.next(pool_state, :handle_cancelled, [context, pool_state])
    end

    def handle_pool_cast(message, pool_state) do
      TestAgent.next(pool_state, :handle_pool_cast, [message, pool_state])
    end

    def handle_pool_call(message, from, pool_state) do
      TestAgent.next(pool_state, :handle_pool_call, [message, from, pool_state])
    end
  end

  defp stateless_pool!(instructions, opts \\ []) do
    start_pool!(StatelessPool, instructions, opts)
  end

  defp stateful_pool!(instructions, opts \\ []) do
    {:ok, agent} = TestAgent.start_link(instructions)
    {agent, start_pool!(StatefulPool, agent, opts)}
  end

  defp start_pool!(worker, arg, opts) do
    opts = Keyword.put_new(opts, :pool_size, 1)

    start_supervised!(
      {NimblePool, [worker: {worker, arg}] ++ opts},
      restart: :temporary
    )
  end

  defp assert_drained(agent) do
    case TestAgent.instructions(agent) do
      [] -> :ok
      instructions -> flunk("pending instructions found: #{inspect(instructions)}")
    end
  end

  describe "start_link/1" do
    test "validates the :worker option" do
      assert_raise ArgumentError, ~r/missing required :worker option/, fn ->
        NimblePool.start_link([])
      end

      assert_raise ArgumentError, ~r/worker must be an atom/, fn ->
        NimblePool.start_link(worker: {"not an atom", []})
      end
    end

    test "validates the :pool_size option" do
      assert_raise ArgumentError, ~r/pool_size must be a positive integer/, fn ->
        NimblePool.start_link(worker: {StatefulPool, []}, pool_size: :not_an_int)
      end

      assert_raise ArgumentError, ~r/pool_size must be a positive integer/, fn ->
        NimblePool.start_link(worker: {StatefulPool, []}, pool_size: 0)
      end

      assert_raise ArgumentError, ~r/pool_size must be a positive integer/, fn ->
        NimblePool.start_link(worker: {StatefulPool, []}, pool_size: -1)
      end
    end
  end

  test "starts the pool with init_pool, checkout, checkin, and terminate" do
    parent = self()

    pool =
      stateless_pool!(
        init_pool: fn next ->
          send(parent, :init_pool)
          {:ok, next}
        end,
        init_worker: fn next -> {:ok, next} end,
        handle_checkout: fn :checkout, _from, next, pool_state ->
          {:ok, :client_state_out, next, pool_state}
        end,
        handle_checkin: fn :client_state_in, _from, next, pool_state ->
          {:ok, next, pool_state}
        end,
        terminate_worker: fn reason, [], state ->
          send(parent, {:terminate, reason})
          {:ok, state}
        end
      )

    assert {:messages, [:init_pool | _]} = Process.info(self(), :messages)
    assert_receive :init_pool

    assert NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
             {:result, :client_state_in}
           end) == :result

    NimblePool.stop(pool, :shutdown)
    assert_receive {:terminate, :shutdown}

    # Assert down from checkout! did not leak
    refute_received {:DOWN, _, _, _, _}
  end

  describe "init" do
    test "raises on invalid return" do
      assert_raise RuntimeError, ~r"{:ok, worker_state, pool_state}", fn ->
        stateless_pool!(init_worker: fn _ -> {:oops} end)
      end
    end
  end

  describe "checkout!" do
    test "exits with noproc for missing process" do
      assert catch_exit(
               NimblePool.checkout!(:unknown, :checkout, fn _ref, state -> {state, state} end)
             ) ==
               {:noproc, {NimblePool, :checkout, [:unknown]}}
    end

    test "exits when pool terminates on checkout" do
      Process.flag(:trap_exit, true)

      pool =
        stateless_pool!(
          init_worker: fn next -> {:ok, next} end,
          handle_checkout: fn :checkout, _from, _next, _pool_state ->
            Process.exit(self(), :kill)
          end
        )

      assert catch_exit(
               NimblePool.checkout!(pool, :checkout, fn _ref, state -> {state, state} end)
             ) ==
               {:killed, {NimblePool, :checkout, [pool]}}
    end

    test "restarts worker on client throw/error/exit during checkout" do
      parent = self()

      pool =
        stateless_pool!(
          init_worker: fn next ->
            send(parent, :started)
            {:ok, next}
          end,
          handle_checkout: fn :checkout, _from, next, pool_state ->
            {:ok, :client_state_out, next, pool_state}
          end,
          handle_checkin: fn :client_state_in, _from, next, pool_state ->
            {:ok, next, pool_state}
          end,
          terminate_worker: fn reason, [], state ->
            send(parent, {:terminate, reason})
            {:ok, state}
          end
        )

      # Started once
      assert_receive :started
      refute_received :started

      assert_raise RuntimeError, "oops", fn ->
        NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out -> raise "oops" end)
      end

      # Terminated and restarted
      assert_receive {:terminate, :error}
      assert_receive :started
      refute_received :started

      # Do a proper checkout now
      assert NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
               {:result, :client_state_in}
             end) == :result

      # Assert down from failed checkout! did not leak
      NimblePool.stop(pool, :shutdown)
      refute_received {:DOWN, _, _, _, _}
      assert_receive {:terminate, :shutdown}
    end

    test "restarts worker on client down during checkout" do
      parent = self()

      pool =
        stateless_pool!(
          init_worker: fn next ->
            send(parent, :started)
            {:ok, next}
          end,
          handle_checkout: fn :checkout, _from, next, pool_state ->
            {:ok, :client_state_out, next, pool_state}
          end,
          handle_checkin: fn :client_state_in, _from, next, pool_state ->
            {:ok, next, pool_state}
          end,
          terminate_worker: fn reason, [], state ->
            send(parent, {:terminate, reason})
            {:ok, state}
          end
        )

      # Started once
      assert_receive :started
      refute_received :started

      {:ok, pid} =
        Task.start(fn ->
          NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
            send(parent, :lock)
            Process.sleep(:infinity)
          end)
        end)

      # Once it is locked we can kill it
      assert_receive :lock
      Process.exit(pid, :you_shall_not_pass)

      # Terminated and restarted
      assert_receive {:terminate, :DOWN}
      assert_receive :started
      refute_received :started

      # Do a proper checkout now
      assert NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
               {:result, :client_state_in}
             end) == :result

      # Assert down from failed checkout! did not leak
      NimblePool.stop(pool, :shutdown)
      refute_received {:DOWN, _, _, _, _}
      assert_receive {:terminate, :shutdown}
    end

    test "does not restart worker on client timeout during checkout" do
      parent = self()

      pool =
        stateless_pool!(
          init_worker: fn next ->
            send(parent, :started)
            {:ok, next}
          end,
          handle_checkout: fn :checkout, _from, next, pool_state ->
            {:ok, :client_state_out, next, pool_state}
          end,
          handle_checkin: fn :client_state_in, _from, next, pool_state ->
            {:ok, next, pool_state}
          end,
          terminate_worker: fn reason, [], state ->
            send(parent, {:terminate, reason})
            {:ok, state}
          end
        )

      # Started once
      assert_receive :started
      refute_received :started

      # Suspend the pool, this will trigger a timeout but the message will be delivered
      :sys.suspend(pool)

      assert catch_exit(
               NimblePool.checkout!(pool, :checkout, fn _, _ -> raise "never invoked" end, 0)
             ) ==
               {:timeout, {NimblePool, :checkout, [pool]}}

      :sys.resume(pool)

      # Do a proper checkout now
      assert NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
               {:result, :client_state_in}
             end) == :result

      # Did not have to start a new worker after the previous timeout
      refute_received :started

      NimblePool.stop(pool, :shutdown)
      assert_receive {:terminate, :shutdown}
    end

    test "does not restart worker on client timeout during unused checkout" do
      parent = self()

      pool =
        stateless_pool!(
          init_worker: fn next ->
            send(parent, :started)
            {:ok, next}
          end,
          handle_checkout: fn :checkout, _from, next, pool_state ->
            {:ok, :client_state_out, next, pool_state}
          end,
          handle_checkin: fn :client_state_in, _from, next, pool_state ->
            {:ok, next, pool_state}
          end,
          handle_checkout: fn :checkout2, _from, next, pool_state ->
            {:ok, :client_state_out2, next, pool_state}
          end,
          handle_checkin: fn :client_state_in2, _from, next, pool_state ->
            {:ok, next, pool_state}
          end,
          terminate_worker: fn reason, [], state ->
            send(parent, {:terminate, reason})
            {:ok, state}
          end
        )

      # Started once
      assert_receive :started
      refute_received :started

      # Checkout the pool in a separate process
      task =
        Task.async(fn ->
          NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
            send(parent, :lock)
            assert_receive :release
            {:result, :client_state_in}
          end)
        end)

      assert_receive :lock

      # Now we do a failed checkout
      assert catch_exit(
               NimblePool.checkout!(pool, :checkout, fn _, _ -> raise "never invoked" end, 0)
             ) ==
               {:timeout, {NimblePool, :checkout, [pool]}}

      # And we release the original checkout
      send(task.pid, :release)
      assert Task.await(task) == :result

      # Terminated and restarted
      refute_received {:terminate, :timeout}
      refute_received :started

      # Do a proper checkout now and it still works
      assert NimblePool.checkout!(pool, :checkout2, fn _ref, :client_state_out2 ->
               {:result, :client_state_in2}
             end) == :result
    end

    # The pool can only reply to an alias from Erlang/OTP 24
    if function_exported?(:erlang, :monitor, 3) do
      test "does not deliver a late reply after a client timeout" do
        parent = self()

        pool =
          stateless_pool!(
            init_worker: fn next -> {:ok, next} end,
            handle_checkout: fn :checkout, {_pid, ref}, next, pool_state when is_reference(ref) ->
              send(parent, :checking_out)

              receive do
                :client_timed_out -> {:ok, :client_state_out, next, pool_state}
              end
            end,
            terminate_worker: fn reason, [], pool_state ->
              send(parent, {:terminate, reason})
              {:ok, pool_state}
            end
          )

        assert catch_exit(
                 NimblePool.checkout!(pool, :checkout, fn _, _ -> raise "never invoked" end, 100)
               ) ==
                 {:timeout, {NimblePool, :checkout, [pool]}}

        # The pool only replies now, and then handles our cancellation
        assert_receive :checking_out
        send(pool, :client_timed_out)
        assert_receive {:terminate, :timeout}

        refute_received _
      end
    end

    test "queues checkouts" do
      parent = self()

      pool =
        stateless_pool!(
          init_worker: fn next -> {:ok, next} end,
          handle_checkout: fn :checkout, _from, next, pool_state ->
            {:ok, :client_state_out, next, pool_state}
          end,
          handle_checkin: fn :client_state_in, _from, next, pool_state ->
            {:ok, next, pool_state}
          end,
          handle_checkout: fn :checkout2, _from, next, pool_state ->
            {:ok, :client_state_out2, next, pool_state}
          end,
          handle_checkin: fn :client_state_in2, _from, next, pool_state ->
            {:ok, next, pool_state}
          end,
          terminate_worker: fn _reason, [], state -> {:ok, state} end
        )

      # Checkout the pool in a separate process
      task1 =
        Task.async(fn ->
          NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
            send(parent, :lock)
            assert_receive :release
            {:result, :client_state_in}
          end)
        end)

      assert_receive :lock

      # Checkout the pool in another process
      task2 =
        Task.async(fn ->
          NimblePool.checkout!(pool, :checkout2, fn _ref, :client_state_out2 ->
            {:result, :client_state_in2}
          end)
        end)

      # Release them
      send(task1.pid, :release)
      assert Task.await(task1) == :result
      assert Task.await(task2) == :result
    end

    test "concurrent checkouts on eager pool" do
      parent = self()

      pool =
        stateless_pool!(
          [
            init_worker: fn next -> {:ok, next} end,
            handle_checkout: fn :checkout, _from, next, pool_state ->
              {:ok, :client_state_out, next, pool_state}
            end,
            handle_checkin: fn :client_state_in, _from, next, pool_state ->
              {:ok, next, pool_state}
            end,
            terminate_worker: fn _reason, [], state -> {:ok, state} end
          ],
          pool_size: 2,
          lazy: false
        )

      task1 =
        Task.async(fn ->
          NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
            send(parent, :lock)
            assert_receive :release
            {:result, :client_state_in}
          end)
        end)

      assert_receive :lock

      task2 =
        Task.async(fn ->
          NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
            send(parent, :lock)
            assert_receive :release
            {:result, :client_state_in}
          end)
        end)

      assert_receive :lock

      task3 =
        Task.async(fn ->
          assert catch_exit(
                   NimblePool.checkout!(pool, :checkout, fn _, _ -> raise "never invoked" end, 1)
                 )
        end)

      assert Task.await(task3) ==
               {:timeout, {NimblePool, :checkout, [pool]}}

      send(task1.pid, :release)
      send(task2.pid, :release)
      assert Task.await(task1) == :result
      assert Task.await(task2) == :result
    end

    test "concurrent checkouts on lazy pool" do
      parent = self()

      pool =
        stateless_pool!(
          [
            init_worker: fn next -> {:ok, next} end,
            handle_checkout: fn :checkout, _from, next, pool_state ->
              {:ok, :client_state_out, next, pool_state}
            end,
            handle_checkin: fn :client_state_in, _from, next, pool_state ->
              {:ok, next, pool_state}
            end,
            terminate_worker: fn _reason, [], state -> {:ok, state} end
          ],
          pool_size: 2,
          lazy: true
        )

      task1 =
        Task.async(fn ->
          NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
            send(parent, :lock)
            assert_receive :release
            {:result, :client_state_in}
          end)
        end)

      assert_receive :lock

      task2 =
        Task.async(fn ->
          NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
            send(parent, :lock)
            assert_receive :release
            {:result, :client_state_in}
          end)
        end)

      assert_receive :lock

      task3 =
        Task.async(fn ->
          assert catch_exit(
                   NimblePool.checkout!(pool, :checkout, fn _, _ -> raise "never invoked" end, 1)
                 )
        end)

      assert Task.await(task3) ==
               {:timeout, {NimblePool, :checkout, [pool]}}

      send(task1.pid, :release)
      send(task2.pid, :release)
      assert Task.await(task1) == :result
      assert Task.await(task2) == :result
    end

    test "eager checkouts" do
      {_, pool} =
        stateful_pool!(
          [
            init_worker: fn next -> {:ok, :worker1, next} end,
            init_worker: fn next -> {:ok, :worker2, next} end,
            handle_checkout: fn :checkout, _from, :worker1, pool_state ->
              {:ok, :client_state_out, :worker1, pool_state}
            end,
            handle_checkin: fn :client_state_in, _from, :worker1, pool_state ->
              {:ok, :worker1, pool_state}
            end,
            handle_checkout: fn :checkout, _from, :worker2, pool_state ->
              {:ok, :client_state_out, :worker2, pool_state}
            end,
            handle_checkin: fn :client_state_in, _from, :worker2, pool_state ->
              {:ok, :worker1, pool_state}
            end,
            terminate_worker: fn _reason, _, state -> {:ok, state} end,
            terminate_worker: fn _reason, _, state -> {:ok, state} end
          ],
          pool_size: 2
        )

      assert NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
               {:result, :client_state_in}
             end) ==
               :result

      assert NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
               {:result, :client_state_in}
             end) ==
               :result

      NimblePool.stop(pool, :shutdown)
    end

    test "lazy checkouts" do
      {_, pool} =
        stateful_pool!(
          [
            init_worker: fn next -> {:ok, :worker1, next} end,
            handle_checkout: fn :checkout, _from, :worker1, pool_state ->
              {:ok, :client_state_out, :worker1, pool_state}
            end,
            handle_checkin: fn :client_state_in, _from, :worker1, pool_state ->
              {:ok, :worker1, pool_state}
            end,
            handle_checkout: fn :checkout, _from, :worker1, pool_state ->
              {:ok, :client_state_out, :worker1, pool_state}
            end,
            handle_checkin: fn :client_state_in, _from, :worker1, pool_state ->
              {:ok, :worker1, pool_state}
            end,
            terminate_worker: fn _reason, _, state -> {:ok, state} end
          ],
          pool_size: 2,
          lazy: true
        )

      assert NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
               {:result, :client_state_in}
             end) ==
               :result

      assert NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
               {:result, :client_state_in}
             end) ==
               :result

      NimblePool.stop(pool, :shutdown)
    end

    test "lazy concurrent checkouts" do
      {_, pool} =
        stateful_pool!(
          [
            init_worker: fn next -> {:ok, :worker1, next} end,
            handle_checkout: fn :checkout1, _from, :worker1, pool_state ->
              {:ok, :client_state_out1, :worker1, pool_state}
            end,
            init_worker: fn next -> {:ok, :worker2, next} end,
            handle_checkout: fn :checkout2, _from, :worker2, pool_state ->
              {:ok, :client_state_out2, :worker2, pool_state}
            end,
            handle_checkin: fn :client_state_in1, _from, :worker1, pool_state ->
              {:ok, :worker1, pool_state}
            end,
            handle_checkin: fn :client_state_in2, _from, :worker2, pool_state ->
              {:ok, :worker2, pool_state}
            end,
            terminate_worker: fn _reason, _, state -> {:ok, state} end,
            terminate_worker: fn _reason, _, state -> {:ok, state} end
          ],
          pool_size: 2,
          lazy: true
        )

      parent = self()

      {:ok, child} =
        Task.start_link(fn ->
          assert NimblePool.checkout!(pool, :checkout1, fn _ref, :client_state_out1 ->
                   send(parent, :checked_out)
                   assert_receive(:resume)
                   {:result, :client_state_in1}
                 end) == :result

          send(parent, :checked_in)
        end)

      assert_receive :checked_out

      assert NimblePool.checkout!(pool, :checkout2, fn _ref, :client_state_out2 ->
               send(child, :resume)
               assert_receive :checked_in
               {:result, :client_state_in2}
             end) ==
               :result

      NimblePool.stop(pool, :shutdown)
    end
  end

  describe "handle_info" do
    test "is invoked for all children" do
      parent = self()

      pool =
        stateless_pool!(
          [
            init_worker: fn next -> {:ok, next} end,
            handle_info: fn :handle_info, next ->
              send(parent, :info)
              {:ok, next}
            end,
            terminate_worker: fn _reason, [], state -> {:ok, state} end
          ],
          pool_size: 2
        )

      send(pool, :handle_info)

      assert_receive :info
      assert_receive :info
    end

    test "forwards DOWN messages" do
      ref = make_ref()
      parent = self()

      pool =
        stateless_pool!(
          [
            init_worker: fn next -> {:ok, next} end,
            handle_info: fn msg, next ->
              send(parent, msg)
              {:ok, next}
            end,
            terminate_worker: fn _reason, [], state -> {:ok, state} end
          ],
          pool_size: 2
        )

      send(pool, {:DOWN, ref, :process, parent, :shutdown})

      assert_receive {:DOWN, ^ref, :process, ^parent, :shutdown}
      assert_receive {:DOWN, ^ref, :process, ^parent, :shutdown}
    end

    test "forwards ref messages" do
      ref = make_ref()
      parent = self()

      pool =
        stateless_pool!(
          [
            init_worker: fn next -> {:ok, next} end,
            handle_info: fn msg, next ->
              send(parent, msg)
              {:ok, next}
            end,
            terminate_worker: fn _reason, [], state -> {:ok, state} end
          ],
          pool_size: 2
        )

      send(pool, {ref, :ok})

      assert_receive {^ref, :ok}
      assert_receive {^ref, :ok}
    end

    test "forwards exit messages" do
      parent = self()

      pool =
        stateless_pool!(
          [
            init_worker: fn next -> {:ok, next} end,
            handle_info: fn msg, next ->
              send(parent, msg)
              {:ok, next}
            end,
            terminate_worker: fn _reason, [], state -> {:ok, state} end
          ],
          pool_size: 2
        )

      send(pool, {:EXIT, parent, :normal})

      assert_receive {:EXIT, ^parent, :normal}
      assert_receive {:EXIT, ^parent, :normal}
    end
  end

  describe "async" do
    defp async_init(fun) do
      fn next ->
        {:async,
         fn ->
           fun.()
           next
         end}
      end
    end

    test "lazily initializes a connection" do
      parent = self()

      async_init =
        async_init(fn ->
          send(parent, {:async, self()})
          assert_receive(:release)
        end)

      pool =
        stateless_pool!(
          init_worker: async_init,
          handle_checkout: fn :checkout, _from, next, pool_state ->
            {:ok, :client_state_out, next, pool_state}
          end,
          handle_checkin: fn :client_state_in, _from, next, pool_state ->
            {:ok, next, pool_state}
          end,
          terminate_worker: fn reason, [], state ->
            send(parent, {:terminate, reason})
            {:ok, state}
          end
        )

      assert_receive {:async, task}

      assert catch_exit(
               NimblePool.checkout!(pool, :checkout, fn _, _ -> raise "never invoked" end, 50)
             ) ==
               {:timeout, {NimblePool, :checkout, [pool]}}

      send(task, :release)

      assert NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
               {:result, :client_state_in}
             end) ==
               :result
    end

    @tag :capture_log
    test "reinitializes the connection if it fails" do
      parent = self()

      async_init =
        async_init(fn ->
          send(parent, {:async, self()})
          assert_receive({:release, as})
          if as == :error, do: raise("oops"), else: :ok
        end)

      pool =
        stateless_pool!(
          init_worker: async_init,
          handle_checkout: fn :checkout, _from, next, pool_state ->
            {:ok, :client_state_out, next, pool_state}
          end,
          handle_checkin: fn :client_state_in, _from, next, pool_state ->
            {:ok, next, pool_state}
          end,
          terminate_worker: fn reason, [], state ->
            send(parent, {:terminate, reason})
            {:ok, state}
          end
        )

      assert_receive {:async, task}
      send(task, {:release, :error})

      assert_receive {:async, task}
      send(task, {:release, :ok})

      assert NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
               {:result, :client_state_in}
             end) ==
               :result
    end
  end

  describe "remove" do
    test "removes and restarts on checkout" do
      parent = self()

      {agent, pool} =
        stateful_pool!(
          init_worker: fn next ->
            send(parent, :started)
            {:ok, next, next}
          end,
          handle_checkout: fn :checkout, _from, _next, pool_state ->
            {:remove, :restarting, pool_state}
          end,
          terminate_worker: fn reason, _, state ->
            send(parent, {:terminate, reason})
            {:ok, state}
          end,
          init_worker: fn next ->
            send(parent, :restarted)
            {:ok, next, next}
          end,
          handle_checkout: fn :checkout, _from, next, pool_state ->
            {:ok, :client_state_out, next, pool_state}
          end,
          handle_checkin: fn :client_state_in, _from, next, pool_state ->
            {:ok, next, pool_state}
          end,
          terminate_worker: fn reason, _, state ->
            send(parent, {:terminate, reason})
            {:ok, state}
          end
        )

      assert_receive :started

      assert NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
               {:result, :client_state_in}
             end) ==
               :result

      assert_receive :restarted

      NimblePool.stop(pool, :shutdown)
      assert_receive {:terminate, :shutdown}
      assert_drained agent
    end

    test "removes and restarts on checkin" do
      parent = self()

      {agent, pool} =
        stateful_pool!(
          init_worker: fn next ->
            send(parent, :started)
            {:ok, next, next}
          end,
          handle_checkout: fn :checkout, _from, next, pool_state ->
            {:ok, :client_state_out, next, pool_state}
          end,
          handle_checkin: fn :client_state_in, _from, _next, pool_state ->
            {:remove, :restarting, pool_state}
          end,
          terminate_worker: fn reason, _, state ->
            send(parent, {:terminate, reason})
            {:ok, state}
          end,
          init_worker: fn next ->
            send(parent, :restarted)
            {:ok, next, next}
          end,
          handle_checkout: fn :checkout2, _from, next, pool_state ->
            {:ok, :client_state_out2, next, pool_state}
          end,
          handle_checkin: fn :client_state_in2, _from, next, pool_state ->
            {:ok, next, pool_state}
          end,
          terminate_worker: fn reason, _, state ->
            send(parent, {:terminate, reason})
            {:ok, state}
          end
        )

      assert_receive :started

      assert NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
               {:result, :client_state_in}
             end) ==
               :result

      assert_receive :restarted

      assert NimblePool.checkout!(pool, :checkout2, fn _ref, :client_state_out2 ->
               {:result, :client_state_in2}
             end) ==
               :result

      NimblePool.stop(pool, :shutdown)
      assert_receive {:terminate, :shutdown}
      assert_drained agent
    end

    test "removes and restarts on handle_info" do
      parent = self()

      {agent, pool} =
        stateful_pool!(
          init_worker: fn next ->
            send(parent, :started)
            {:ok, next, next}
          end,
          handle_info: fn :remove, _next -> {:remove, :restarting} end,
          terminate_worker: fn reason, _, state ->
            send(parent, {:terminate, reason})
            {:ok, state}
          end,
          init_worker: fn next ->
            send(parent, :restarted)
            {:ok, next, next}
          end,
          handle_checkout: fn :checkout, _from, next, pool_state ->
            {:ok, :client_state_out, next, pool_state}
          end,
          handle_checkin: fn :client_state_in, _from, next, pool_state ->
            {:ok, next, pool_state}
          end,
          terminate_worker: fn reason, _, state ->
            send(parent, {:terminate, reason})
            {:ok, state}
          end
        )

      assert_receive :started
      assert send(pool, :remove)
      assert_receive :restarted

      assert NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
               {:result, :client_state_in}
             end) ==
               :result

      NimblePool.stop(pool, :shutdown)
      assert_receive {:terminate, :shutdown}
      assert_drained agent
    end
  end

  describe "errors" do
    @describetag :capture_log

    test "restarts on client exit/throw/error during checkout" do
      parent = self()

      {agent, pool} =
        stateful_pool!(
          init_worker: fn next -> {:ok, next, next} end,
          handle_checkout: fn :checkout, _from, _next, pool_state ->
            {:ok, :client_state_out, :server_state_out, pool_state}
          end,
          handle_cancelled: fn :checked_out, _pool_state -> :ok end,
          terminate_worker: fn reason, :server_state_out, state ->
            send(parent, {:terminate, reason})
            {:ok, state}
          end,
          init_worker: fn next ->
            send(parent, :init)
            {:ok, next, next}
          end,
          terminate_worker: fn reason, _, state ->
            send(parent, {:terminate, reason})
            {:ok, state}
          end
        )

      assert_raise RuntimeError, fn ->
        NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
          raise "oops"
        end)
      end

      assert_receive {:terminate, :error}
      # The pool starts the new worker after it calls terminate_worker.
      assert_receive :init
      NimblePool.stop(pool, :shutdown)
      assert_receive {:terminate, :shutdown}
      assert_drained agent
    end

    test "restarts on client exit/throw/error during checkout with updated state" do
      parent = self()

      {agent, pool} =
        stateful_pool!(
          init_worker: fn next -> {:ok, next, next} end,
          handle_checkout: fn :checkout, _from, _next, pool_state ->
            {:ok, :client_state_out, :server_state_out, pool_state}
          end,
          handle_update: fn :update, _next, pool_state ->
            {:ok, :updated_state, pool_state}
          end,
          handle_cancelled: fn :checked_out, _pool_state -> :ok end,
          terminate_worker: fn reason, :updated_state, pool_state ->
            send(parent, {:terminate, reason})
            {:ok, pool_state}
          end,
          init_worker: fn next ->
            send(parent, :init)
            {:ok, next, next}
          end,
          terminate_worker: fn reason, _, pool_state ->
            send(parent, {:terminate, reason})
            {:ok, pool_state}
          end
        )

      assert_raise RuntimeError, fn ->
        NimblePool.checkout!(pool, :checkout, fn ref, :client_state_out ->
          NimblePool.update(ref, :update)
          raise "oops"
        end)
      end

      assert_receive {:terminate, :error}
      # The pool starts the new worker after it calls terminate_worker.
      assert_receive :init
      NimblePool.stop(pool, :shutdown)
      assert_receive {:terminate, :shutdown}
      assert_drained agent
    end

    test "restarts on init failure without blocking main loop" do
      parent = self()

      {agent, pool} =
        stateful_pool!(
          [
            init_worker: fn next -> {:ok, next, next} end,
            init_worker: fn next -> {:ok, next, next} end,
            handle_checkout: fn :checkout, _from, next, pool_state ->
              {:ok, :client_state_out, next, pool_state}
            end,
            handle_checkin: fn :client_state_in, _from, _next, pool_state ->
              {:remove, :checkin, pool_state}
            end,
            terminate_worker: fn reason, _, state ->
              send(parent, {:terminate, reason})
              {:ok, state}
            end,
            init_worker: fn _next ->
              send(parent, :initializing)
              assert_receive(:release)
              raise "oops"
            end,
            handle_info: fn message, next ->
              send(parent, {:info, message})
              {:ok, next}
            end,
            init_worker: fn _next ->
              assert_receive(:release)
              raise "oops"
            end,
            init_worker: fn next ->
              send(parent, :init)
              {:ok, next, next}
            end,
            terminate_worker: fn reason, _, state ->
              send(parent, {:terminate, reason})
              {:ok, state}
            end,
            terminate_worker: fn reason, _, state ->
              send(parent, {:terminate, reason})
              {:ok, state}
            end
          ],
          pool_size: 2
        )

      assert NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
               {:result, :client_state_in}
             end) ==
               :result

      assert_receive {:terminate, :checkin}
      # The pool reinitializes the worker after it calls terminate_worker,
      # so wait until it does before sending it more messages.
      assert_receive :initializing
      send(pool, :not_blocked)
      send(pool, :release)
      assert_receive {:info, :not_blocked}
      send(pool, :release)
      assert_receive :init

      NimblePool.stop(pool, :shutdown)
      assert_receive {:terminate, :shutdown}
      assert_receive {:terminate, :shutdown}
      assert_drained agent
    end

    test "restarts on handle_checkout failure" do
      parent = self()

      {agent, pool} =
        stateful_pool!(
          init_worker: fn next -> {:ok, next, next} end,
          handle_checkout: fn :checkout, _from, _next, _pool_state -> raise "oops" end,
          terminate_worker: fn reason, _, state ->
            send(parent, {:terminate, reason})
            {:ok, state}
          end,
          init_worker: fn next -> {:ok, next, next} end,
          handle_checkout: fn :checkout, _from, next, pool_state ->
            {:ok, :client_state_out, next, pool_state}
          end,
          handle_checkin: fn :client_state_in, _from, next, pool_state ->
            {:ok, next, pool_state}
          end,
          terminate_worker: fn reason, _, state ->
            send(parent, {:terminate, reason})
            {:ok, state}
          end
        )

      assert NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
               {:result, :client_state_in}
             end) ==
               :result

      assert_receive {:terminate, %RuntimeError{}}
      NimblePool.stop(pool, :shutdown)
      assert_receive {:terminate, :shutdown}
      assert_drained agent
    end

    test "restarts on handle_checkin failure" do
      parent = self()

      {agent, pool} =
        stateful_pool!(
          init_worker: fn next -> {:ok, next, next} end,
          handle_checkout: fn :checkout, _from, next, pool_state ->
            {:ok, :client_state_out, next, pool_state}
          end,
          handle_checkin: fn :client_state_in, _from, _next, _pool_state -> raise "oops" end,
          terminate_worker: fn reason, _, state ->
            send(parent, {:terminate, reason})
            {:ok, state}
          end,
          init_worker: fn next -> {:ok, next, next} end,
          handle_checkout: fn :checkout2, _from, next, pool_state ->
            {:ok, :client_state_out2, next, pool_state}
          end,
          handle_checkin: fn :client_state_in2, _from, next, pool_state ->
            {:ok, next, pool_state}
          end,
          terminate_worker: fn reason, _, state ->
            send(parent, {:terminate, reason})
            {:ok, state}
          end
        )

      assert NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
               {:result, :client_state_in}
             end) ==
               :result

      assert_receive {:terminate, %RuntimeError{}}

      assert NimblePool.checkout!(pool, :checkout2, fn _ref, :client_state_out2 ->
               {:result, :client_state_in2}
             end) ==
               :result

      NimblePool.stop(pool, :shutdown)
      assert_receive {:terminate, :shutdown}
      assert_drained agent
    end

    test "restarts on handle_info failure" do
      parent = self()

      {agent, pool} =
        stateful_pool!(
          init_worker: fn next -> {:ok, next, next} end,
          handle_info: fn _msg, _next -> raise "oops" end,
          terminate_worker: fn reason, _, state ->
            send(parent, {:terminate, reason})
            {:ok, state}
          end,
          init_worker: fn next -> {:ok, next, next} end,
          handle_checkout: fn :checkout, _from, next, pool_state ->
            {:ok, :client_state_out, next, pool_state}
          end,
          handle_checkin: fn :client_state_in, _from, next, pool_state ->
            {:ok, next, pool_state}
          end,
          terminate_worker: fn reason, _, state ->
            send(parent, {:terminate, reason})
            {:ok, state}
          end
        )

      send(pool, :oops)
      assert_receive {:terminate, %RuntimeError{}}

      assert NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
               {:result, :client_state_in}
             end) ==
               :result

      NimblePool.stop(pool, :shutdown)
      assert_receive {:terminate, :shutdown}
      assert_drained agent
    end

    test "discards terminate failure" do
      parent = self()

      {agent, pool} =
        stateful_pool!(
          init_worker: fn next -> {:ok, next, next} end,
          handle_info: fn _msg, _next -> {:remove, :unused} end,
          terminate_worker: fn :unused, _, _ -> raise "oops" end,
          init_worker: fn next ->
            send(parent, :init)
            {:ok, next, next}
          end,
          handle_checkout: fn :checkout, _from, next, pool_state ->
            {:ok, :client_state_out, next, pool_state}
          end,
          handle_checkin: fn :client_state_in, _from, next, pool_state ->
            {:ok, next, pool_state}
          end,
          terminate_worker: fn reason, _, state ->
            send(parent, {:terminate, reason})
            {:ok, state}
          end
        )

      send(pool, :oops)
      assert_receive :init

      assert NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
               {:result, :client_state_in}
             end) ==
               :result

      NimblePool.stop(pool, :shutdown)
      assert_receive {:terminate, :shutdown}
      assert_drained agent
    end
  end

  describe "handle_enqueue" do
    test "executes handle_enqueue/2 when defined" do
      defmodule PoolWithHandleEnqueue do
        @behaviour NimblePool

        def init_worker(:parent) do
          {:ok, :child1, :parent1}
        end

        def handle_enqueue(:command, :parent1) do
          {:ok, :wrapped_command, :parent2}
        end

        def handle_checkout(:wrapped_command, _from, :child1, :parent2) do
          {:ok, :client_command, :child2, :parent3}
        end

        def handle_checkin(:checkin_command, _from, :child2, :parent3) do
          {:ok, :child3, :parent4}
        end
      end

      pool = start_pool!(PoolWithHandleEnqueue, :parent, [])

      assert NimblePool.checkout!(pool, :command, fn _, :client_command ->
               {:ok, :checkin_command}
             end) == :ok

      NimblePool.stop(pool, :shutdown)
    end
  end

  describe "skip" do
    defmodule SkippedCheckoutException do
      defexception message: "skipped checkout!"
    end

    test "skips checkout and does not restart worker when handle_checkout returns :skip tuple" do
      defmodule PoolThatSkipsOnHandleCheckout do
        @behaviour NimblePool

        def init_worker(parent) do
          send(parent, :init_worker)
          {:ok, parent, parent}
        end

        def handle_checkout(:skip, _from, _parent, pool_state) do
          {:skip, SkippedCheckoutException, pool_state}
        end

        def handle_checkout(_command, _from, parent, pool_state) do
          {:ok, parent, parent, pool_state}
        end
      end

      parent = self()
      pool = start_pool!(PoolThatSkipsOnHandleCheckout, parent, [])

      assert_receive :init_worker

      assert_raise(
        SkippedCheckoutException,
        ~r/skipped checkout!/,
        fn ->
          NimblePool.checkout!(pool, :skip, fn _ref, state -> {state, state} end)
        end
      )

      assert Process.info(self(), :monitors) == {:monitors, []}
      refute_receive :init_worker

      assert NimblePool.checkout!(pool, :checkout, fn _ref, state -> {:result, state} end) ==
               :result
    end

    test "handle_checkout will not be called and worker will not restart if handle_enqueue returns :skip tuple" do
      defmodule PoolThatSkipsOnEnqueue do
        @behaviour NimblePool

        def init_worker(:init) do
          {:ok, :client, :will_skip}
        end

        def handle_checkout(:command, _from, :client, :handle_checkout) do
          {:ok, :client_command, :client, :checked_out}
        end

        def handle_enqueue(:skip, :will_skip) do
          {:skip, SkippedCheckoutException, :will_checkout}
        end

        def handle_enqueue(:checkout, :will_checkout) do
          {:ok, :command, :handle_checkout}
        end
      end

      pool = start_pool!(PoolThatSkipsOnEnqueue, :init, [])

      assert_raise(SkippedCheckoutException, ~r/skipped checkout/, fn ->
        NimblePool.checkout!(pool, :skip, fn _ref, :client_command ->
          raise "this will never be called"
        end)
      end)

      assert NimblePool.checkout!(pool, :checkout, fn _ref, :client_command -> {:ok, :ok} end) ==
               :ok
    end
  end

  describe "handle_ping" do
    test "ping only idle workers" do
      parent = self()

      {_, pool} =
        stateful_pool!(
          [
            init_worker: fn next -> {:ok, :worker1, next} end,
            init_worker: fn next -> {:ok, :worker2, next} end,
            init_worker: fn next -> {:ok, :worker3, next} end,
            handle_checkout: fn :checkout, _from, worker_state, pool_state ->
              {:ok, :client_state_out, worker_state, pool_state}
            end,
            handle_checkin: fn :client_state_in, _from, worker_state, pool_state ->
              {:ok, worker_state, pool_state}
            end,
            handle_ping: fn worker, _pool_state ->
              send(parent, {:ping, worker})
              {:ok, worker}
            end,
            handle_ping: fn worker, _pool_state ->
              send(parent, {:ping, worker})
              {:ok, worker}
            end,
            terminate_worker: fn _reason, _, state -> {:ok, state} end,
            terminate_worker: fn _reason, _, state -> {:ok, state} end,
            terminate_worker: fn _reason, _, state -> {:ok, state} end
          ],
          pool_size: 3,
          worker_idle_timeout: 5
        )

      :timer.sleep(3)

      assert NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
               {:result, :client_state_in}
             end) == :result

      assert_receive({:ping, :worker2})
      assert_receive({:ping, :worker3})

      refute_received({:ping, :worker1})

      NimblePool.stop(pool, :shutdown)
    end

    test "update worker state if handle_ping return {:ok, new_worker_state}" do
      parent = self()

      {_, pool} =
        stateful_pool!(
          [
            init_worker: fn next -> {:ok, :worker1, next} end,
            handle_ping: fn :worker1, _pool_state ->
              send(parent, :pong)
              {:ok, :new_worker_state}
            end,
            handle_checkout: fn :checkout, _from, worker_state, pool_state ->
              assert worker_state == :new_worker_state
              {:ok, :client_state_out, worker_state, pool_state}
            end,
            handle_checkin: fn :client_state_in, _from, :new_worker_state, pool_state ->
              {:ok, :new_worker_state, pool_state}
            end,
            terminate_worker: fn _reason, _, state -> {:ok, state} end
          ],
          worker_idle_timeout: 5
        )

      assert_receive(:pong)

      assert NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
               {:result, :client_state_in}
             end) == :result

      NimblePool.stop(pool, :shutdown)
    end

    test "terminate worker if handle_ping return {:remove, user_reason}" do
      parent = self()

      pool =
        stateless_pool!(
          [
            init_pool: fn next ->
              {:ok, next}
            end,
            init_worker: fn next -> {:ok, next} end,
            handle_ping: fn _next, _pool_state ->
              send(parent, :pong)
              {:remove, :some_reason}
            end,
            terminate_worker: fn reason, [], state ->
              send(parent, {:terminate, reason})
              {:ok, state}
            end
          ],
          worker_idle_timeout: 5
        )

      Process.monitor(pool)

      assert_receive(:pong)

      assert_receive {:terminate, :some_reason}
      refute_received({:DOWN, _, :process, ^pool, {:shutdown, :some_reason}})
    end

    test "terminate pool if handle_ping return {:stop, reason}" do
      parent = self()

      pool =
        stateless_pool!(
          [
            init_pool: fn next ->
              {:ok, next}
            end,
            init_worker: fn next -> {:ok, next} end,
            handle_ping: fn _next, _pool_state ->
              send(parent, :pong)
              {:stop, :some_reason}
            end,
            terminate_worker: fn reason, [], state ->
              send(parent, {:terminate, reason})
              {:ok, state}
            end
          ],
          worker_idle_timeout: 5
        )

      Process.monitor(pool)

      assert_receive(:pong)

      :timer.sleep(3)

      assert_received {:terminate, {:shutdown, :some_reason}}
      assert_received {:DOWN, _, :process, ^pool, {:shutdown, :some_reason}}
    end

    test "ping workers in order and do not change workers sequence" do
      parent = self()

      {_, pool} =
        stateful_pool!(
          [
            init_worker: fn next -> {:ok, :worker1, next} end,
            init_worker: fn next -> {:ok, :worker2, next} end,
            init_worker: fn next -> {:ok, :worker3, next} end,
            handle_ping: fn :worker1, _pool_state ->
              send(parent, {:pong, :worker1})
              {:ok, :worker1}
            end,
            handle_ping: fn :worker2, _pool_state ->
              send(parent, {:pong, :worker2})
              {:ok, :worker2}
            end,
            handle_ping: fn :worker3, _pool_state ->
              send(parent, {:pong, :worker3})
              {:ok, :worker3}
            end,
            handle_ping: fn :worker1, _pool_state ->
              send(parent, {:pong, :worker1})
              {:ok, :worker1}
            end,
            handle_ping: fn :worker2, _pool_state ->
              send(parent, {:pong, :worker2})
              {:ok, :worker2}
            end,
            handle_ping: fn :worker3, _pool_state ->
              send(parent, {:pong, :worker3})
              {:ok, :worker3}
            end,
            terminate_worker: fn _reason, _, state -> {:ok, state} end,
            terminate_worker: fn _reason, _, state -> {:ok, state} end,
            terminate_worker: fn _reason, _, state -> {:ok, state} end
          ],
          pool_size: 3,
          worker_idle_timeout: 5
        )

      assert_receive({:pong, :worker1})
      assert_receive({:pong, :worker2})
      assert_receive({:pong, :worker3})

      assert_receive({:pong, :worker1})
      assert_receive({:pong, :worker2})
      assert_receive({:pong, :worker3})

      NimblePool.stop(pool, :shutdown)
    end

    test "ping only max_idle_pings workers each verification cycle " do
      parent = self()

      {_, pool} =
        stateful_pool!(
          [
            init_worker: fn next -> {:ok, :worker1, next} end,
            init_worker: fn next -> {:ok, :worker2, next} end,
            init_worker: fn next -> {:ok, :worker3, next} end,
            handle_ping: fn worker, _pool_state ->
              send(parent, {:pong, worker})
              {:ok, worker}
            end,
            handle_ping: fn worker, _pool_state ->
              send(parent, {:pong, worker})
              {:ok, worker}
            end,
            terminate_worker: fn _reason, _, state -> {:ok, state} end,
            terminate_worker: fn _reason, _, state -> {:ok, state} end,
            terminate_worker: fn _reason, _, state -> {:ok, state} end
          ],
          pool_size: 3,
          worker_idle_timeout: 5,
          max_idle_pings: 2
        )

      assert_receive({:pong, :worker1})
      assert_receive({:pong, :worker2})
      refute_received({:pong, :worker3})

      NimblePool.stop(pool, :shutdown)
    end

    test "Bug - Do not remove worker on verification cycle" do
      parent = self()

      {_, pool} =
        stateful_pool!(
          [
            init_worker: fn next -> {:ok, :worker1, next} end,
            handle_checkout: fn :checkout, _from, :worker1, pool_state ->
              {:ok, :client_state_out, :worker1, pool_state}
            end,
            handle_checkin: fn :client_state_in, _from, :worker1, pool_state ->
              {:ok, :worker1, pool_state}
            end,
            handle_ping: fn _next, _pool_state ->
              send(parent, :pong)
              {:stop, :some_reason}
            end,
            terminate_worker: fn _reason, _, state -> {:ok, state} end
          ],
          pool_size: 1,
          lazy: true,
          worker_idle_timeout: 5
        )

      Process.monitor(pool)

      assert NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
               Process.sleep(1)
               {:result, :client_state_in}
             end) ==
               :result

      assert_receive(:pong)

      assert_receive {:DOWN, _, :process, ^pool, {:shutdown, :some_reason}}
    end
  end

  describe "terminate_pool" do
    test "should terminate workers and call parent when terminating" do
      parent = self()

      {_, pool} =
        stateful_pool!(
          [
            init_worker: fn next -> {:ok, :worker1, next} end,
            terminate_worker: fn reason, worker, state ->
              send(parent, {:terminated_worker, worker, reason, System.monotonic_time()})
              {:ok, state}
            end,
            terminate_pool: fn reason, _state ->
              send(parent, {:terminated_pool, reason, System.monotonic_time()})
              :ok
            end
          ],
          pool_size: 1
        )

      NimblePool.stop(pool, :shutdown)

      assert_receive {:terminated_worker, :worker1, :shutdown, termination_time_worker}
      assert_receive {:terminated_pool, :shutdown, termination_time_pool}

      assert termination_time_pool > termination_time_worker
    end
  end

  describe "handle_cancelled" do
    test "should run when client raise after checkout" do
      parent = self()

      {_, pool} =
        stateful_pool!(
          [
            init_worker: fn next -> {:ok, :worker1, next} end,
            handle_checkout: fn :checkout, _from, worker_state, pool_state ->
              {:ok, :client_state_out, worker_state, pool_state}
            end,
            handle_cancelled: fn :checked_out, _pool_state ->
              send(parent, :ping)
              :ok
            end,
            terminate_worker: fn _reason, _, state -> {:ok, state} end,
            init_worker: fn next ->
              send(parent, :restarted)
              {:ok, :worker2, next}
            end,
            terminate_worker: fn _reason, _, state -> {:ok, state} end
          ],
          pool_size: 1
        )

      assert_raise(
        RuntimeError,
        fn ->
          NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
            raise "unexpected error"
          end)
        end
      )

      assert_receive(:ping)
      assert_receive(:restarted)

      NimblePool.stop(pool, :shutdown)
    end

    test "should run when checkout timeout and known request ref" do
      parent = self()

      {_, pool} =
        stateful_pool!(
          [
            init_worker: fn next -> {:ok, :worker1, next} end,
            handle_checkout: fn :checkout, _from, worker_state, pool_state ->
              {:ok, :client_state_out, worker_state, pool_state}
            end,
            handle_cancelled: fn :queued, _pool_state ->
              send(parent, :ping)
              :ok
            end,
            handle_checkin: fn :client_state_in, _from, next, pool_state ->
              {:ok, next, pool_state}
            end,
            terminate_worker: fn _reason, _, state -> {:ok, state} end
          ],
          pool_size: 1
        )

      task1 =
        Task.async(fn ->
          NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
            send(parent, :lock)
            assert_receive :release
            {:result, :client_state_in}
          end)
        end)

      assert_receive :lock

      assert {:timeout, {NimblePool, :checkout, _}} =
               catch_exit(
                 NimblePool.checkout!(
                   pool,
                   :checkout,
                   fn _ref, :client_state_out -> raise "should never execute this line" end,
                   1
                 )
               )

      send(task1.pid, :release)
      assert Task.await(task1) == :result

      assert_receive(:ping)

      NimblePool.stop(pool, :shutdown)
    end

    test "should run when checkout timeout and unkown request ref" do
      parent = self()

      {_, pool} =
        stateful_pool!(
          [
            init_worker: fn next -> {:ok, :worker1, next} end,
            handle_cancelled: fn :queued, _pool_state ->
              send(parent, :ping)
              :ok
            end,
            handle_checkout: fn :checkout, _from, worker_state, pool_state ->
              {:ok, :client_state_out, worker_state, pool_state}
            end,
            handle_checkin: fn :client_state_in, _from, next, pool_state ->
              {:ok, next, pool_state}
            end,
            terminate_worker: fn _reason, _, state -> {:ok, state} end
          ],
          pool_size: 1
        )

      :sys.suspend(pool)

      assert {:timeout, {NimblePool, :checkout, _}} =
               catch_exit(
                 NimblePool.checkout!(
                   pool,
                   :checkout,
                   fn _ref, :client_state_out -> raise "should never execute this line" end,
                   1
                 )
               )

      :sys.resume(pool)

      assert_receive(:ping)

      assert NimblePool.checkout!(pool, :checkout, fn _ref, :client_state_out ->
               {:result, :client_state_in}
             end) == :result

      NimblePool.stop(pool, :shutdown)
    end
  end

  describe "handle_pool_cast" do
    test "terminates an empty pool" do
      {agent, pool} =
        stateful_pool!(
          [
            handle_pool_cast: fn :terminate, pool_state ->
              {:stop, {:shutdown, :idle}, pool_state}
            end
          ],
          lazy: true
        )

      ref = Process.monitor(pool)
      NimblePool.cast(pool, :terminate)

      assert_receive {:DOWN, ^ref, :process, ^pool, {:shutdown, :idle}}
      assert_drained agent
    end

    test "terminates the pool once idle for 1 second" do
      defmodule IdlePool do
        @behaviour NimblePool

        @check_interval 100
        @idle_timeout 1_000

        defp now_ms, do: System.monotonic_time(:millisecond)

        def init_pool(parent) do
          NimblePool.cast_after(self(), :check_idle, @check_interval)
          {:ok, %{parent: parent, checked_out: 0, last_checkout_ms: now_ms()}}
        end

        def init_worker(pool_state), do: {:ok, :worker, pool_state}

        def handle_checkout(:checkout, _from, worker, pool_state) do
          checked_out = pool_state.checked_out + 1
          pool_state = %{pool_state | checked_out: checked_out, last_checkout_ms: now_ms()}
          {:ok, worker, worker, pool_state}
        end

        def handle_checkin(worker, _from, _old_worker, pool_state) do
          {:ok, worker, %{pool_state | checked_out: pool_state.checked_out - 1}}
        end

        def handle_pool_cast(:check_idle, pool_state) do
          idle_ms = now_ms() - pool_state.last_checkout_ms

          if pool_state.checked_out == 0 and idle_ms >= @idle_timeout do
            {:stop, {:shutdown, :idle}, pool_state}
          else
            send(pool_state.parent, :busy)
            NimblePool.cast_after(self(), :check_idle, @check_interval)
            {:noreply, pool_state}
          end
        end
      end

      Process.flag(:trap_exit, true)
      parent = self()
      {:ok, pool} = NimblePool.start_link(worker: {IdlePool, parent}, lazy: true)
      checkout_requested_ms = System.monotonic_time(:millisecond)

      holder =
        Task.async(fn ->
          NimblePool.checkout!(pool, :checkout, fn _from, worker ->
            send(parent, :checked_out)
            assert_receive :release, 1_000
            {:ok, worker}
          end)
        end)

      assert_receive :checked_out
      assert_receive :busy, 500

      send(holder.pid, :release)
      assert Task.await(holder) == :ok

      assert_receive {:EXIT, ^pool, {:shutdown, :idle}}, 2_000
      assert System.monotonic_time(:millisecond) - checkout_requested_ms >= 1_000
    end
  end

  describe "handle_pool_call" do
    test "replies to the caller" do
      {agent, pool} =
        stateful_pool!(
          [handle_pool_call: fn :ping, _from, pool_state -> {:reply, :pong, pool_state} end],
          lazy: true
        )

      assert NimblePool.call(pool, :ping) == :pong

      NimblePool.stop(pool, :shutdown)
      assert_drained agent
    end
  end
end
