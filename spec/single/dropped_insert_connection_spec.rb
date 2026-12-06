# frozen_string_literal: true

RSpec.describe 'Insert on a connection that drops before its response' do
  let(:table) { 'dropped_insert_connection' }
  let(:connection) { ActiveRecord::Base.connection }

  # The next INSERT reaches the server and is applied, then the connection drops before its
  # response reaches the caller.
  def drop_next_insert_response
    dropped = false
    allow_any_instance_of(Net::HTTP).to receive(:post).and_wrap_original do |post, path, body, headers|
      response = post.call(path, body, headers)
      next response if dropped || !body.to_s.lstrip.start_with?('INSERT')

      dropped = true
      raise EOFError, 'end of file reached'
    end
  end

  def row_count
    connection.select_value("SELECT count() FROM #{table} FINAL").to_i
  end

  before do
    connection.execute("CREATE TABLE #{table} (id UInt64, version UInt64) ENGINE = ReplacingMergeTree(version) ORDER BY id")
  end

  after do
    RSpec::Mocks.space.reset_all
    connection.execute("DROP TABLE IF EXISTS #{table}")
  end

  context 'with retry_inserts_on_connection_error on the connection' do
    let(:adapter) do
      ActiveRecord::Base.clickhouse_connection(
        ActiveRecord::Base.configurations.configs_for(env_name: 'default').first.configuration_hash
                          .merge(retry_inserts_on_connection_error: true)
      )
    end

    it 'sends the insert again on a new session, and later queries read their own results' do
      drop_next_insert_response

      expect(adapter.exec_insert_all("INSERT INTO #{table} (id, version) VALUES (1, 1)", 'Bulk Insert')).to be(true)
      expect(adapter.select_value("SELECT count() FROM #{table} FINAL").to_i).to eq(1)
      expect(adapter.select_value('SELECT 2')).to eq(2)
    end
  end

  context 'with retry_inserts_on_connection_error on a model' do
    let(:model) do
      table_name = table
      Class.new(ActiveRecord::Base) do
        self.table_name = table_name
        self.primary_key = 'id'
        self.retry_inserts_on_connection_error = true

        def self.name
          'RetryingModel'
        end
      end
    end

    it 'retries create!' do
      drop_next_insert_response

      model.create!(id: 1, version: 1)

      expect(row_count).to eq(1)
    end

    it 'retries insert_all' do
      drop_next_insert_response

      model.insert_all([{ id: 1, version: 1 }, { id: 2, version: 1 }])

      expect(row_count).to eq(2)
    end

    it 'does not retry the inserts of another model' do
      other = Class.new(ActiveRecord::Base) do
        self.table_name = 'dropped_insert_connection'
        self.primary_key = 'id'

        def self.name
          'OtherModel'
        end
      end
      drop_next_insert_response

      expect { other.insert_all([{ id: 1, version: 1 }]) }.to raise_error(EOFError)
    end

    it 'raises ActiveRecord::ConnectionFailed when the retry drops too' do
      allow_any_instance_of(Net::HTTP).to receive(:post).and_wrap_original do |post, path, body, headers|
        response = post.call(path, body, headers)
        raise EOFError, 'end of file reached' if body.to_s.lstrip.start_with?('INSERT')

        response
      end

      expect { model.create!(id: 1, version: 1) }.to raise_error(ActiveRecord::ConnectionFailed)
    end
  end
end
