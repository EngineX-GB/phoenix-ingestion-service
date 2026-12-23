import mysql
from mysql.connector import DataError

from analytics.AnalyticsUtil import AnalyticsUtil


class LinkAnalyticsProcessor:

    def __init__(self):
        pass

    """
    2026-11-28: Experimental code to create a basic graph with hops of 5
    """

    def get_linked_users(self, user_ids: list[str], not_user_ids: [str], relationship):
        mydb = mysql.connector.connect(
            host="localhost",
            user="root",
            password="root",
            database="dev_db_phoenix"
        )
        user_id_list = []
        mysql_cursor = mydb.cursor()
        user_ids_list_string = ",".join(f"'{x}'" for x in user_ids)
        not_user_id_list_string = "''" if len(not_user_ids) == 0 else ",".join(f"'{x}'" for x in not_user_ids)

        query1 = f"SELECT user_id_2 FROM tbl_link where user_id_1 in ({user_ids_list_string}) and user_id_2 not in ({not_user_id_list_string}) and relationship = '{relationship}'"
        print("Query>> " + query1)
        mysql_cursor.execute(query1)
        resultset_userids = mysql_cursor.fetchall()
        for (user_id,) in resultset_userids:
            user_id_list.append(user_id)
        mysql_cursor.close()
        mydb.close()
        print(f"PASS | Input: {len(user_ids)} with output: {len(resultset_userids)} records")
        return user_id_list

    def get_user_2_list(self, user_id_list: list[str], starting_iteration_number, number_of_iterations, cursor):
        query1 = f"select user_id_2 from tbl_link where user_id_1 in ({AnalyticsUtil.join_strings_from_list(user_id_list)})"
        cursor.execute(query1)
        user_id_list.clear()
        resultset_userids = cursor.fetchall()
        for (user_id,) in resultset_userids:
            user_id_list.append(user_id)
        starting_iteration_number = starting_iteration_number + 1
        if starting_iteration_number < number_of_iterations:
            self.get_user_2_list(user_id_list, starting_iteration_number, number_of_iterations, cursor)
        else:
            # don't iterate and check the status of the clients to see if they have any red flags associated with them.
            red_flag_query = f"SELECT user_id from tbl_client where user_id in ({AnalyticsUtil.join_strings_from_list(user_id_list)}) and preference_list like '%" + AnalyticsUtil.lookup_data(
                "BK") + "%'"
            cursor.execute(red_flag_query)
            resultset = cursor.fetchall()
            for (bad_user,) in resultset:
                print("BK_User : " + bad_user)


if __name__ == "__main__":
    c = LinkAnalyticsProcessor()
    not_p_list = []
    not_sp_list = []

    list_0_input = ["5304595"]
    list_1_sp_to_p = c.get_linked_users(list_0_input, [], "SP_TO_P")
    not_sp_list.extend(list_0_input)
    list_2_p_to_sp = c.get_linked_users(list_1_sp_to_p, not_sp_list, "P_TO_SP")
    not_p_list.extend(list_1_sp_to_p)
    list_3_sp_to_p = c.get_linked_users(list_2_p_to_sp, not_p_list, "SP_TO_P")
    not_sp_list.extend(list_2_p_to_sp)
    list_4_p_to_sp = c.get_linked_users(list_3_sp_to_p, not_sp_list, "P_TO_SP")
    not_p_list.extend(list_3_sp_to_p)
    list_5_sp_to_p = c.get_linked_users(list_4_p_to_sp, not_p_list, "SP_TO_P")
