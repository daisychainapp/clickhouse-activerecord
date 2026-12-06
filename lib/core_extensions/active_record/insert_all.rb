module CoreExtensions
  module ActiveRecord
    module InsertAll

      # `insert_all` and `upsert_all` on a model that sets `retry_inserts_on_connection_error`.
      def execute
        insert_connection = respond_to?(:connection, true) ? connection : model.connection
        return super unless model.retry_inserts_on_connection_error && insert_connection.respond_to?(:retrying_inserts)

        insert_connection.retrying_inserts { super }
      end

      # The `Relation#settings_values` of the relation that runs the insert.
      # Rails 7.1 builds InsertAll from the model inside the relation's `scoping` block and keeps no
      # relation, so `model.all` gives that relation back, the same way it gives one to Rails 7.2.
      def settings_values
        relation = ::ActiveRecord::version >= Gem::Version.new('7.2') ? @relation : model.all
        relation.settings_values
      end
    end
  end
end
