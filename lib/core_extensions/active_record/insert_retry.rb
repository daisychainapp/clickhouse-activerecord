# frozen_string_literal: true

module CoreExtensions
  module ActiveRecord
    # `create` and `save` of a new record on a model that sets `retry_inserts_on_connection_error`.
    # `insert_all` takes the `InsertAll` path instead.
    module InsertRetry
      # Rails 7.2 and later pass the connection first, Rails 7.1 does not pass it.
      def _insert_record(*args, **kwargs)
        return super unless retry_inserts_on_connection_error

        insert_connection = args.first.is_a?(::ActiveRecord::ConnectionAdapters::AbstractAdapter) ? args.first : connection
        return super unless insert_connection.respond_to?(:retrying_inserts)

        insert_connection.retrying_inserts { super }
      end
    end
  end
end
