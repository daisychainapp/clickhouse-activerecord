# frozen_string_literal: true

RSpec.describe 'Index definition SQL' do
  let(:connection) { ActiveRecord::Base.connection }

  def index_sql(expression)
    definition = ActiveRecord::ConnectionAdapters::Clickhouse::IndexDefinition.new('some', 'idx', expression, 'minmax', 1,
                                                                                 first: nil, after: nil, if_exists: nil, if_not_exists: nil)
    connection.send(:schema_creation).accept(definition)
  end

  it 'sends a single expression as written' do
    expect(index_sql('int1 * int2')).to eq('INDEX idx int1 * int2 TYPE minmax GRANULARITY 1')
  end

  it 'sends a tuple as written' do
    expect(index_sql('(int1 * int2, date)')).to eq('INDEX idx (int1 * int2, date) TYPE minmax GRANULARITY 1')
  end

  it 'wraps a list of expressions into one tuple' do
    expect(index_sql('int1, lower(name)')).to eq('INDEX idx (int1, lower(name)) TYPE minmax GRANULARITY 1')
  end

  it 'does not wrap a function call with several arguments' do
    expect(index_sql('tokens(lower(name), 1)')).to eq('INDEX idx tokens(lower(name), 1) TYPE minmax GRANULARITY 1')
  end
end
