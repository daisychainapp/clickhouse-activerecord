# frozen_string_literal: true

RSpec.describe 'Insert on a connection that drops before its response' do
  let(:config) do
    ActiveRecord::Base.configurations.configs_for(env_name: 'default').first.configuration_hash
                      .merge(retry_inserts_on_connection_error: true)
  end
  let(:adapter) { ActiveRecord::Base.clickhouse_connection(config) }
  let(:table) { 'dropped_insert_connection' }

  before do
    adapter.execute("CREATE TABLE #{table} (id UInt64, version UInt64) ENGINE = ReplacingMergeTree(version) ORDER BY id")
    dropped = false
    # The request reaches the server, then the socket closes before the status line is read.
    allow(Net::HTTPResponse).to receive(:read_new).and_wrap_original do |read_new, socket|
      next read_new.call(socket) if dropped

      dropped = true
      raise EOFError, 'end of file reached'
    end
  end

  after do
    RSpec::Mocks.space.proxy_for(Net::HTTPResponse).reset
    adapter.execute("DROP TABLE IF EXISTS #{table}")
  end

  it 'sends the insert again on a new session, and later queries read their own results' do
    expect(adapter.exec_insert_all("INSERT INTO #{table} (id, version) VALUES (1, 1)", 'Bulk Insert')).to be(true)

    expect(adapter.select_value("SELECT count() FROM #{table} FINAL")).to eq(1)
    expect(adapter.select_value('SELECT 2')).to eq(2)
  end
end
