package edu.neusoft.business.rest;

import edu.neusoft.business.model.domain.User;
import edu.neusoft.business.model.request.LoginUserRequest;
import edu.neusoft.business.model.request.RegisterUserRequest;
import edu.neusoft.business.service.UserService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseBody;

/**
 * 用户相关REST API
 *
 * 提供用户登录和注册功能。
 *
 * @author yuxiang
 */
@RequestMapping("/rest/users")
@RestController
public class UserRestApi {

    @Autowired
    private UserService userService;

    /**
     * 用户登录
     */
    @RequestMapping(value = "/login", produces = "application/json", method = RequestMethod.GET)
    public Model login(@RequestParam("username") String username,
                       @RequestParam("password") String password,
                       Model model) {
        User user = userService.loginUser(new LoginUserRequest(username, password));
        model.addAttribute("success", user != null);
        model.addAttribute("user", user);
        return model;
    }

    /**
     * 用户注册
     */
    @RequestMapping(value = "/register", produces = "application/json", method = RequestMethod.GET)
    public Model addUser(@RequestParam("username") String username,
                         @RequestParam("password") String password,
                         Model model) {
        if (userService.checkUserExist(username)) {
            model.addAttribute("success", false);
            model.addAttribute("message", "Username already exists.");
            return model;
        }
        model.addAttribute("success", userService.registerUser(new RegisterUserRequest(username, password)));
        return model;
    }
}
