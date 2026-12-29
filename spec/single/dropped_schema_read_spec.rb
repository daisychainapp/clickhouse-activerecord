# frozen_string_literal: true

RSpec.describe 'Schema query on a connection that drops before its response' do
  let(:table) { 'dropped_schema_read' }
  let(:connection) { ActiveRecord::Base.connection }
  let(:model) do
    table_name = table
    Class.new(ActiveRecord::Base) do
      self.table_name = table_name

      def self.name
        'DroppedSchemaReadModel'
      end
    end
  end

  # Drops the connection for the first `times` statements that start with `prefix`. Returns the
  # list those statements are recorded in, the ones that got through included.
  def drop_statements(prefix, times:)
    sent = []
    allow_any_instance_of(Net::HTTP).to receive(:post).and_wrap_original do |post, path, body, headers|
      if body.to_s.lstrip.start_with?(prefix)
        sent << body
        raise EOFError, 'end of file reached' if sent.size <= times
      end
      post.call(path, body, headers)
    end
    sent
  end

  before do
    connection.execute("CREATE TABLE #{table} (id UInt64, name String) ENGINE = MergeTree ORDER BY id")
    connection.schema_cache.clear!
  end

  after do
    RSpec::Mocks.space.reset_all
    connection.execute("DROP TABLE IF EXISTS #{table}")
  end

  it 'creates the first record of a model whose columns are not loaded yet' do
    sent = drop_statements('DESCRIBE TABLE', times: 1)

    model.create!(id: 1, name: 'a')

    expect(sent.size).to eq(2)
    expect(connection.select_value("SELECT count() FROM #{table}").to_i).to eq(1)
  end

  it 'reads the primary key again' do
    sent = drop_statements('SHOW COLUMNS', times: 1)

    expect(connection.primary_keys(table)).to eq(['id'])
    expect(sent.size).to eq(2)
  end

  it 'raises ConnectionFailed when the retry drops too' do
    sent = drop_statements('DESCRIBE TABLE', times: 2)

    expect { connection.columns(table) }.to raise_error(ActiveRecord::ConnectionFailed)
    expect(sent.size).to eq(2)
  end

  it 'does not repeat a statement that changes something' do
    sent = drop_statements('CREATE DATABASE', times: 1)

    expect { connection.create_database('dropped_schema_read_db') }.to raise_error(EOFError)
    expect(sent.size).to eq(1)
  end
end
